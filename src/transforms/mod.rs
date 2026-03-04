use crate::config::{TransformConfig, TransformKindConfig};
use crate::error::{LogpipeError, Result};
use crate::event::Event;

pub mod enricher;
pub mod filter;
pub mod parser;
pub mod sampler;

pub trait Transform: Send + Sync {
    fn name(&self) -> &str;
    fn process(&self, event: Event) -> Option<Event>;
}

pub fn build_transform(config: &TransformConfig) -> Result<Box<dyn Transform>> {
    match &config.kind {
        TransformKindConfig::Filter { condition } => Ok(Box::new(filter::FilterTransform::new(
            &config.name,
            condition,
        )?)),
        TransformKindConfig::Parser { format, pattern } => Ok(Box::new(
            parser::ParserTransform::new(&config.name, *format, pattern.clone())?,
        )),
        TransformKindConfig::Enricher { fields } => Ok(Box::new(enricher::EnricherTransform::new(
            &config.name,
            fields.clone(),
        ))),
        TransformKindConfig::Sampler { sample_rate } => {
            let rate = u32::try_from(*sample_rate).map_err(|_| {
                LogpipeError::Config(format!(
                    "transform '{}' sample_rate exceeds u32::MAX",
                    config.name
                ))
            })?;
            Ok(Box::new(sampler::SamplerTransform::new(&config.name, rate)))
        }
    }
}
