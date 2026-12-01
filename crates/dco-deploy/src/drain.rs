use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crate::DeploymentError;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DrainPlan {
    pub drain_timeout: Duration,
    pub grace_period: Duration,
}

impl DrainPlan {
    pub fn new(drain_timeout: Duration, grace_period: Duration) -> Result<Self, DeploymentError> {
        if drain_timeout.is_zero() || grace_period.is_zero() {
            return Err(DeploymentError::Drain(
                "drain timeout and grace period must be greater than zero".to_owned(),
            ));
        }
        Ok(Self {
            drain_timeout,
            grace_period,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DrainPhase {
    Running,
    Draining,
    Stopped,
}

struct DrainState {
    phase: DrainPhase,
    active_work: usize,
    deadline: Option<Instant>,
}

struct DrainInner {
    plan: DrainPlan,
    state: Mutex<DrainState>,
}

#[derive(Clone)]
pub struct DrainController {
    inner: Arc<DrainInner>,
}

impl DrainController {
    pub fn new(plan: DrainPlan) -> Self {
        Self {
            inner: Arc::new(DrainInner {
                plan,
                state: Mutex::new(DrainState {
                    phase: DrainPhase::Running,
                    active_work: 0,
                    deadline: None,
                }),
            }),
        }
    }

    pub fn plan(&self) -> DrainPlan {
        self.inner.plan
    }

    pub fn phase(&self) -> Result<DrainPhase, DeploymentError> {
        Ok(self
            .inner
            .state
            .lock()
            .map_err(|_| DeploymentError::LockPoisoned)?
            .phase)
    }

    pub fn active_work(&self) -> Result<usize, DeploymentError> {
        Ok(self
            .inner
            .state
            .lock()
            .map_err(|_| DeploymentError::LockPoisoned)?
            .active_work)
    }

    /// Stop accepting new work and start the drain deadline. Calling twice is
    /// idempotent while draining.
    pub fn begin_drain(&self) -> Result<(), DeploymentError> {
        let mut state = self
            .inner
            .state
            .lock()
            .map_err(|_| DeploymentError::LockPoisoned)?;
        match state.phase {
            DrainPhase::Running => {
                state.phase = DrainPhase::Draining;
                state.deadline = Some(Instant::now() + self.inner.plan.drain_timeout);
                Ok(())
            }
            DrainPhase::Draining => Ok(()),
            DrainPhase::Stopped => Err(DeploymentError::Drain(
                "runtime is already stopped".to_owned(),
            )),
        }
    }

    /// Admit one unit of work. Dropping the guard marks completion.
    pub fn try_begin_work(&self) -> Result<DrainGuard, DeploymentError> {
        let mut state = self
            .inner
            .state
            .lock()
            .map_err(|_| DeploymentError::LockPoisoned)?;
        if state.phase != DrainPhase::Running {
            return Err(DeploymentError::Drain(
                "runtime is draining and cannot accept new work".to_owned(),
            ));
        }
        state.active_work = state.active_work.saturating_add(1);
        drop(state);
        Ok(DrainGuard {
            inner: Arc::clone(&self.inner),
        })
    }

    /// Return true when the runtime can stop. The grace period forces stop even
    /// if work remains after the drain deadline.
    pub fn try_stop(&self, now: Instant) -> Result<bool, DeploymentError> {
        let mut state = self
            .inner
            .state
            .lock()
            .map_err(|_| DeploymentError::LockPoisoned)?;
        if state.phase != DrainPhase::Draining {
            return Ok(false);
        }
        let forced = state
            .deadline
            .map(|deadline| now >= deadline + self.inner.plan.grace_period)
            .unwrap_or(false);
        if state.active_work == 0 || forced {
            state.phase = DrainPhase::Stopped;
            return Ok(true);
        }
        Ok(false)
    }
}

pub struct DrainGuard {
    inner: Arc<DrainInner>,
}

impl Drop for DrainGuard {
    fn drop(&mut self) {
        if let Ok(mut state) = self.inner.state.lock() {
            state.active_work = state.active_work.saturating_sub(1);
        }
    }
}
