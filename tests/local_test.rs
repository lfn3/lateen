//! `#[rpc(local)]` services carry any `Send + 'static` type over the `Direct`
//! format, and portable services run over `Direct` too.

use std::sync::{Arc, Mutex};

use lateen::{CallError, Direct, InMemoryTransport, rpc};
use tokio::sync::{mpsc, oneshot};

// Neither serializable nor cloneable, so only a local service can carry it.
pub struct Job {
    name: String,
    done: oneshot::Sender<usize>,
}

#[derive(Debug, PartialEq)]
pub struct Busy(Arc<str>);

#[rpc(local)]
pub trait Jobs {
    async fn submit(&self, job: Job) -> Result<(), Busy>;
    async fn watch(&self, events: mpsc::UnboundedSender<String>);
    async fn log(&self) -> Arc<Mutex<Vec<String>>>;
    async fn forget(&self, name: String);
}

#[derive(Default)]
struct Runner {
    log: Arc<Mutex<Vec<String>>>,
    watcher: Mutex<Option<mpsc::UnboundedSender<String>>>,
}

impl Runner {
    fn record(&self, entry: String) {
        if let Some(watcher) = &*self.watcher.lock().unwrap() {
            let _ = watcher.send(entry.clone());
        }
        self.log.lock().unwrap().push(entry);
    }
}

impl Jobs for Runner {
    async fn submit(&self, job: Job) -> Result<(), Busy> {
        if job.name == "busy" {
            return Err(Busy(job.name.into()));
        }
        let _ = job.done.send(job.name.len());
        self.record(job.name);
        Ok(())
    }

    async fn watch(&self, events: mpsc::UnboundedSender<String>) {
        *self.watcher.lock().unwrap() = Some(events);
    }

    async fn log(&self) -> Arc<Mutex<Vec<String>>> {
        self.log.clone()
    }

    async fn forget(&self, name: String) {
        self.log.lock().unwrap().retain(|entry| *entry != name);
    }
}

fn jobs() -> JobsClient<InMemoryTransport<Direct>> {
    let transport = InMemoryTransport::<Direct>::builder()
        .register(JobsDispatcher::new(Runner::default()))
        .build();
    JobsClient::new(transport)
}

#[tokio::test]
async fn local_services_move_values_that_cannot_be_encoded() {
    let client = jobs();
    let (events, mut seen) = mpsc::unbounded_channel();
    client.watch(events).await.unwrap();

    let (done, finished) = oneshot::channel();
    let job = Job {
        name: "backup".into(),
        done,
    };
    client.submit(job).await.unwrap();

    assert_eq!(finished.await.unwrap(), 6);
    assert_eq!(seen.recv().await.unwrap(), "backup");
}

#[tokio::test]
async fn local_services_return_shared_state() {
    let client = jobs();
    let (done, _finished) = oneshot::channel();
    let job = Job {
        name: "index".into(),
        done,
    };
    client.submit(job).await.unwrap();

    // The handler's own Arc comes back, not a copy.
    let log = client.log().await.unwrap();
    client.forget("index".into()).await.unwrap();
    assert!(log.lock().unwrap().is_empty());
}

#[tokio::test]
async fn local_services_return_errors_of_any_type() {
    let client = jobs();
    let (done, _finished) = oneshot::channel();
    let job = Job {
        name: "busy".into(),
        done,
    };
    let refused = client.submit(job).await;
    assert!(matches!(refused, Err(CallError::Service(Busy(name))) if &*name == "busy"));
}

#[tokio::test]
async fn local_services_can_fire_and_forget() {
    let client = jobs();
    let (done, _finished) = oneshot::channel();
    let job = Job {
        name: "nightly".into(),
        done,
    };
    client.submit(job).await.unwrap();

    // In memory, a fire-and-forget call has run by the time it returns.
    client
        .forget("nightly".into())
        .fire_and_forget()
        .await
        .unwrap();

    let log = client.log().await.unwrap();
    assert!(log.lock().unwrap().is_empty());
}

#[rpc]
pub trait Echo {
    async fn echo(&self, text: String) -> Result<String, String>;
}

struct Repeat;

impl Echo for Repeat {
    async fn echo(&self, text: String) -> Result<String, String> {
        if text.is_empty() {
            Err("nothing to echo".into())
        } else {
            Ok(text)
        }
    }
}

#[tokio::test]
async fn portable_services_run_over_direct() {
    let transport = InMemoryTransport::<Direct>::builder()
        .register(EchoDispatcher::new(Repeat))
        .build();
    let client = EchoClient::new(transport);

    assert_eq!(client.echo("hi".into()).await.unwrap(), "hi");
    let refused = client.echo(String::new()).await;
    assert!(matches!(refused, Err(CallError::Service(e)) if e == "nothing to echo"));
}
