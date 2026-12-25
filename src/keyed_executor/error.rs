use std::{
    error::Error,
    fmt::{self, Display},
};

#[derive(Debug)]
pub enum ExecutorError<SourceError, TaskError> {
    Source(SourceError),
    Task(TaskError),
    Worker(Box<dyn Error + Send + 'static>),
}

impl<SourceError, TaskError> Error for ExecutorError<SourceError, TaskError>
where
    SourceError: Error + 'static,
    TaskError: Error + 'static,
{
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Source(err) => Some(err),
            Self::Task(err) => Some(err),
            Self::Worker(err) => Some(err.as_ref()),
        }
    }
}

impl<SourceError, TaskError> Display for ExecutorError<SourceError, TaskError>
where
    SourceError: Error,
    TaskError: Error,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Source(err) => write!(f, "source failed: {err}"),
            Self::Task(err) => write!(f, "task failed: {err}"),
            Self::Worker(err) => write!(f, "worker failed: {err}"),
        }
    }
}
