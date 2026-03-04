use rand::Rng;

use crate::event::Event;

use super::Transform;

pub struct SamplerTransform {
    name: String,
    sample_rate: u32,
}

impl SamplerTransform {
    pub fn new(name: impl Into<String>, sample_rate: u32) -> Self {
        Self {
            name: name.into(),
            sample_rate: sample_rate.max(1),
        }
    }
}

impl Transform for SamplerTransform {
    fn name(&self) -> &str {
        &self.name
    }

    fn process(&self, event: Event) -> Option<Event> {
        if self.sample_rate <= 1 {
            return Some(event);
        }

        if rand::thread_rng().gen_ratio(1, self.sample_rate) {
            Some(event)
        } else {
            None
        }
    }
}
