use std::collections::{HashMap, HashSet};
use std::sync::{Arc, RwLock};

use dco_core::{Skill, SkillManifest};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum RegistryError {
    #[error("skill ID cannot be empty")]
    EmptyId,
    #[error("skill '{0}' is already registered")]
    Duplicate(String),
    #[error("skill registry lock was poisoned")]
    LockPoisoned,
}

#[derive(Default)]
pub struct SkillRegistry {
    skills: RwLock<HashMap<String, Arc<dyn Skill>>>,
}

impl SkillRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register(&self, skill: Arc<dyn Skill>) -> Result<(), RegistryError> {
        let id = skill.manifest().id;
        if id.trim().is_empty() {
            return Err(RegistryError::EmptyId);
        }

        let mut skills = self
            .skills
            .write()
            .map_err(|_| RegistryError::LockPoisoned)?;
        if skills.contains_key(&id) {
            return Err(RegistryError::Duplicate(id));
        }
        skills.insert(id, skill);
        Ok(())
    }

    pub fn get(&self, id: &str) -> Result<Option<Arc<dyn Skill>>, RegistryError> {
        let skills = self
            .skills
            .read()
            .map_err(|_| RegistryError::LockPoisoned)?;
        Ok(skills.get(id).cloned())
    }

    /// Return a stable, sorted snapshot of registered capability manifests.
    pub fn catalog(&self) -> Result<Vec<SkillManifest>, RegistryError> {
        let skills = self
            .skills
            .read()
            .map_err(|_| RegistryError::LockPoisoned)?;
        let mut manifests: Vec<_> = skills.values().map(|skill| skill.manifest()).collect();
        manifests.sort_by(|left, right| left.id.cmp(&right.id));
        Ok(manifests)
    }

    /// Find capabilities by matching query terms against IDs, descriptions and tags.
    /// This is intentionally transparent lexical discovery, not semantic search.
    pub fn discover(&self, query: &str, limit: usize) -> Result<Vec<SkillManifest>, RegistryError> {
        if limit == 0 {
            return Ok(Vec::new());
        }

        let query_terms = tokenize(query);
        if query_terms.is_empty() {
            return Ok(Vec::new());
        }

        let mut ranked: Vec<(usize, SkillManifest)> = self
            .catalog()?
            .into_iter()
            .filter_map(|manifest| {
                let searchable = format!(
                    "{} {} {}",
                    manifest.id,
                    manifest.description,
                    manifest.tags.join(" ")
                );
                let candidate_terms = tokenize(&searchable);
                let score = query_terms
                    .iter()
                    .filter(|term| candidate_terms.contains(*term))
                    .count();
                (score > 0).then_some((score, manifest))
            })
            .collect();

        ranked.sort_by(|(left_score, left), (right_score, right)| {
            right_score
                .cmp(left_score)
                .then_with(|| left.id.cmp(&right.id))
        });

        Ok(ranked
            .into_iter()
            .take(limit)
            .map(|(_, manifest)| manifest)
            .collect())
    }

    pub fn list(&self) -> Result<Vec<String>, RegistryError> {
        let skills = self
            .skills
            .read()
            .map_err(|_| RegistryError::LockPoisoned)?;
        let mut ids: Vec<_> = skills.keys().cloned().collect();
        ids.sort();
        Ok(ids)
    }
}

fn tokenize(value: &str) -> HashSet<String> {
    value
        .split(|character: char| !character.is_alphanumeric())
        .filter(|term| term.len() > 2)
        .map(str::to_ascii_lowercase)
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use dco_core::{ExecutionMode, SkillContext, SkillError};
    use serde_json::Value;

    struct TestSkill(SkillManifest);

    #[async_trait]
    impl Skill for TestSkill {
        fn manifest(&self) -> SkillManifest {
            self.0.clone()
        }

        async fn execute(&self, _context: SkillContext, input: Value) -> Result<Value, SkillError> {
            Ok(input)
        }
    }

    #[test]
    fn discovery_ranks_matching_capabilities_and_respects_limit() {
        let registry = SkillRegistry::new();
        registry
            .register(Arc::new(TestSkill(
                SkillManifest::new(
                    "text.uppercase",
                    "Convert text to uppercase.",
                    "0.1.0",
                    ExecutionMode::Deterministic,
                    vec![],
                )
                .with_tags(vec![
                    "text".into(),
                    "uppercase".into(),
                    "transform".into(),
                ]),
            )))
            .unwrap();
        registry
            .register(Arc::new(TestSkill(
                SkillManifest::new(
                    "text.word_count",
                    "Count words in text.",
                    "0.1.0",
                    ExecutionMode::Deterministic,
                    vec![],
                )
                .with_tags(vec!["text".into(), "count".into(), "words".into()]),
            )))
            .unwrap();

        let found = registry.discover("uppercase", 1).unwrap();
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].id, "text.uppercase");
    }

    #[test]
    fn catalog_is_sorted_by_skill_id() {
        let registry = SkillRegistry::new();
        for id in ["z.last", "a.first"] {
            registry
                .register(Arc::new(TestSkill(SkillManifest::new(
                    id,
                    "test capability",
                    "0.1.0",
                    ExecutionMode::Deterministic,
                    vec![],
                ))))
                .unwrap();
        }

        let ids: Vec<_> = registry
            .catalog()
            .unwrap()
            .into_iter()
            .map(|m| m.id)
            .collect();
        assert_eq!(ids, vec!["a.first", "z.last"]);
    }
}
