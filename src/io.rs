use std::future::ready;
use tokio::sync::mpsc::{self, error::SendError};

pub trait InputReader<Key, In> {
    fn read(&mut self) -> impl Future<Output = Option<(Key, In)>>;
}

impl<Key, In> InputReader<Key, In> for mpsc::Receiver<(Key, In)> {
    fn read(&mut self) -> impl Future<Output = Option<(Key, In)>> {
        self.recv()
    }
}

impl<Key, In> InputReader<Key, In> for mpsc::UnboundedReceiver<(Key, In)> {
    fn read(&mut self) -> impl Future<Output = Option<(Key, In)>> {
        self.recv()
    }
}

pub trait OutputWriter<Key, Out, Err> {
    fn write(&mut self, out: Result<(Key, Out), String>) -> impl Future<Output = Result<(), Err>>;
}

impl<Key, Out> OutputWriter<Key, Out, SendError<Result<(Key, Out), String>>>
    for mpsc::Sender<Result<(Key, Out), String>>
{
    fn write(
        &mut self,
        out: Result<(Key, Out), String>,
    ) -> impl Future<Output = Result<(), SendError<Result<(Key, Out), String>>>> {
        self.send(out)
    }
}

impl<Key, Out> OutputWriter<Key, Out, SendError<Result<(Key, Out), String>>>
    for mpsc::UnboundedSender<Result<(Key, Out), String>>
{
    fn write(
        &mut self,
        out: Result<(Key, Out), String>,
    ) -> impl Future<Output = Result<(), SendError<Result<(Key, Out), String>>>> {
        ready(self.send(out))
    }
}

// impl<Key, Out> OutputWriter<Key, Out, String>
//     for oneshot::Sender<String>
// {
//     fn write(
//         &mut self,
//         out: Result<(Key, Out), String>,
//     ) -> impl Future<Output = Result<(), String>> {
//         if let Err(err) = out {
//             ready(self.send(err))
//         } else {
//             ready(Ok(()))
//         }
//     }
// }
