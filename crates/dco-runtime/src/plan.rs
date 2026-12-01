use std::collections::{HashMap, HashSet, VecDeque};

use serde_json::Value;
use thiserror::Error;

/// A reference that copies one top-level field from a completed node's output
/// into the input object of a dependent node.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InputBinding {
    pub target_field: String,
    pub source_node: String,
    pub source_field: String,
}

impl InputBinding {
    pub fn new(
        target_field: impl Into<String>,
        source_node: impl Into<String>,
        source_field: impl Into<String>,
    ) -> Self {
        Self {
            target_field: target_field.into(),
            source_node: source_node.into(),
            source_field: source_field.into(),
        }
    }
}

/// One skill invocation in an execution plan.
#[derive(Debug, Clone)]
pub struct ExecutionNode {
    pub id: String,
    pub skill_id: String,
    /// Optional exact version for remote-only capabilities not installed locally.
    pub skill_version: Option<String>,
    pub input: Value,
    pub depends_on: Vec<String>,
    pub bindings: Vec<InputBinding>,
}

impl ExecutionNode {
    pub fn new(id: impl Into<String>, skill_id: impl Into<String>, input: Value) -> Self {
        Self {
            id: id.into(),
            skill_id: skill_id.into(),
            skill_version: None,
            input,
            depends_on: Vec::new(),
            bindings: Vec::new(),
        }
    }

    /// Pin this node to an exact skill version. If omitted, the coordinator
    /// resolves the version from its local registry before placement.
    pub fn with_skill_version(mut self, version: impl Into<String>) -> Self {
        self.skill_version = Some(version.into());
        self
    }

    pub fn depends_on(mut self, node_id: impl Into<String>) -> Self {
        self.depends_on.push(node_id.into());
        self
    }

    pub fn bind(
        mut self,
        target_field: impl Into<String>,
        source_node: impl Into<String>,
        source_field: impl Into<String>,
    ) -> Self {
        self.bindings
            .push(InputBinding::new(target_field, source_node, source_field));
        self
    }
}

/// A directed acyclic graph of skill invocations.
#[derive(Debug, Clone)]
pub struct ExecutionPlan {
    pub nodes: Vec<ExecutionNode>,
    pub max_concurrency: usize,
}

impl ExecutionPlan {
    pub fn new(nodes: Vec<ExecutionNode>) -> Self {
        Self {
            nodes,
            max_concurrency: 8,
        }
    }

    pub fn with_max_concurrency(mut self, max_concurrency: usize) -> Self {
        self.max_concurrency = max_concurrency;
        self
    }

    /// Validate identifiers, dependency references, bindings and acyclicity
    /// before any skill is executed.
    pub fn validate(&self) -> Result<(), PlanError> {
        if self.nodes.is_empty() {
            return Err(PlanError::EmptyPlan);
        }
        if self.max_concurrency == 0 {
            return Err(PlanError::ZeroConcurrency);
        }

        let mut by_id = HashMap::with_capacity(self.nodes.len());
        for node in &self.nodes {
            if node.id.trim().is_empty() {
                return Err(PlanError::EmptyNodeId);
            }
            if node.skill_id.trim().is_empty() {
                return Err(PlanError::EmptySkillId(node.id.clone()));
            }
            if by_id.insert(node.id.as_str(), node).is_some() {
                return Err(PlanError::DuplicateNode(node.id.clone()));
            }
        }

        let mut indegree: HashMap<&str, usize> = self
            .nodes
            .iter()
            .map(|node| (node.id.as_str(), 0))
            .collect();
        let mut dependents: HashMap<&str, Vec<&str>> = HashMap::new();

        for node in &self.nodes {
            let mut seen_dependencies = HashSet::new();
            for dependency in &node.depends_on {
                if dependency == &node.id {
                    return Err(PlanError::SelfDependency {
                        node: node.id.clone(),
                    });
                }
                if !seen_dependencies.insert(dependency.as_str()) {
                    return Err(PlanError::DuplicateDependency {
                        node: node.id.clone(),
                        dependency: dependency.clone(),
                    });
                }
                if !by_id.contains_key(dependency.as_str()) {
                    return Err(PlanError::UnknownDependency {
                        node: node.id.clone(),
                        dependency: dependency.clone(),
                    });
                }
                *indegree.get_mut(node.id.as_str()).expect("node indexed") += 1;
                dependents
                    .entry(dependency.as_str())
                    .or_default()
                    .push(node.id.as_str());
            }

            let mut targets = HashSet::new();
            for binding in &node.bindings {
                if !node.depends_on.iter().any(|d| d == &binding.source_node) {
                    return Err(PlanError::BindingWithoutDependency {
                        node: node.id.clone(),
                        source_node: binding.source_node.clone(),
                    });
                }
                if !targets.insert(binding.target_field.as_str()) {
                    return Err(PlanError::DuplicateBindingTarget {
                        node: node.id.clone(),
                        target: binding.target_field.clone(),
                    });
                }
            }
        }

        let mut queue: VecDeque<&str> = indegree
            .iter()
            .filter_map(|(id, degree)| (*degree == 0).then_some(*id))
            .collect();
        let mut visited = 0;
        while let Some(id) = queue.pop_front() {
            visited += 1;
            if let Some(children) = dependents.get(id) {
                for child in children {
                    let degree = indegree.get_mut(child).expect("child indexed");
                    *degree -= 1;
                    if *degree == 0 {
                        queue.push_back(child);
                    }
                }
            }
        }
        if visited != self.nodes.len() {
            return Err(PlanError::CycleDetected);
        }

        Ok(())
    }
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum PlanError {
    #[error("execution plan must contain at least one node")]
    EmptyPlan,
    #[error("execution plan concurrency must be greater than zero")]
    ZeroConcurrency,
    #[error("execution node ID cannot be empty")]
    EmptyNodeId,
    #[error("skill ID for node '{0}' cannot be empty")]
    EmptySkillId(String),
    #[error("duplicate execution node '{0}'")]
    DuplicateNode(String),
    #[error("node '{node}' depends on itself")]
    SelfDependency { node: String },
    #[error("node '{node}' declares dependency '{dependency}' more than once")]
    DuplicateDependency { node: String, dependency: String },
    #[error("node '{node}' depends on unknown node '{dependency}'")]
    UnknownDependency { node: String, dependency: String },
    #[error(
        "node '{node}' binds output from '{source_node}', but does not declare it as a dependency"
    )]
    BindingWithoutDependency { node: String, source_node: String },
    #[error("node '{node}' binds multiple outputs to input field '{target}'")]
    DuplicateBindingTarget { node: String, target: String },
    #[error("execution plan contains a dependency cycle")]
    CycleDetected,
}
