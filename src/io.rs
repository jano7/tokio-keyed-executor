use tokio::sync::{broadcast, mpsc};

pub trait InputReader<Key, In> {
    fn read(&mut self) -> impl Future<Output = Option<(Key, In)>> + Send;
}

impl<Key: Send, In: Send> InputReader<Key, In> for mpsc::Receiver<(Key, In)> {
    fn read(&mut self) -> impl Future<Output = Option<(Key, In)>> + Send {
        self.recv()
    }
}

impl<Key: Send, In: Send> InputReader<Key, In> for mpsc::UnboundedReceiver<(Key, In)> {
    fn read(&mut self) -> impl Future<Output = Option<(Key, In)>> + Send {
        self.recv()
    }
}

pub trait OutputWriter<Out, Err> {
    fn write(&mut self, out: Result<Out, Err>) -> impl Future<Output = ()> + Send;
}

impl<Out: Send, Err: Send> OutputWriter<Out, Err> for mpsc::Sender<Result<Out, Err>> {
    async fn write(&mut self, out: Result<Out, Err>) {
        let _ = self.send(out).await; // OK to ignore the error; the channel is either closed or dropped
    }
}

impl<Out: Send, Err: Send> OutputWriter<Out, Err> for mpsc::UnboundedSender<Result<Out, Err>> {
    async fn write(&mut self, out: Result<Out, Err>) {
        let _ = self.send(out); // OK to ignore the error; the channel is either closed or dropped
    }
}

impl<Out: Send, Err: Send> OutputWriter<Out, Err> for broadcast::Sender<Result<Out, Err>> {
    async fn write(&mut self, out: Result<Out, Err>) {
        let _ = self.send(out); // OK to ignore the error; there is no receiver
    }
}

// impl<Key, Out> OutputWriter<Key, Out, String> for mpsc::UnboundedSender<String> {
//     fn write(
//         &mut self,
//         out: Result<(Key, Out), String>,
//     ) -> impl Future<Output = Result<(), String>> {
//         if let Err(err) = out {
//             ready(self.send(err).map_err(|err| err.to_string()))
//         } else {
//             ready(Ok(()))
//         }
//     }
// }

// impl<Key, Out> OutputWriter<Key, Out, String> for () {
//     fn write(&mut self, _: Result<(Key, Out), String>) -> impl Future<Output = Result<(), String>> {
//         ready(Ok(()))
//     }
// }
