//! Compile-time checks that the public futures and types can move between threads.

use noodlebowl::{Client, EventStream, FileRef, RunOptions, Workflow};

fn assert_send<T: Send>(_: &T) {}
fn assert_send_sync<T: Send + Sync>() {}

#[test]
fn futures_are_send() {
    assert_send_sync::<Client>();
    assert_send_sync::<EventStream>();

    let c = Client::new("http://example.com:8188").unwrap();
    let wf = Workflow::parse(r#"{"1": {"class_type": "X", "inputs": {}}}"#).unwrap();
    let file = FileRef::new("x.png", "");
    let mut out = Vec::new();

    let f = c.run(&wf, RunOptions::new());
    assert_send(&f);
    drop(f);
    let f = c.events();
    assert_send(&f);
    drop(f);
    let f = c.cancel_prompt("p");
    assert_send(&f);
    drop(f);
    let f = c.cancel_prompts(["a", "b"]);
    assert_send(&f);
    drop(f);
    let f = c.download(&file, &mut out);
    assert_send(&f);
    drop(f);
}
