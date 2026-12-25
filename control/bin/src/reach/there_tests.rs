use std::io::ErrorKind;

use super::{There, refused_with, there};

#[tokio::test]
async fn a_server_answers_when_it_takes_a_connection_and_when_it_refuses_one() {
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
        .await
        .expect("a port");
    let port = listener.local_addr().expect("its address").port();
    assert_eq!(there("127.0.0.1", port).await, There::Takes);
    drop(listener);
    assert_eq!(
        there("127.0.0.1", port).await,
        There::Refuses,
        "a server whose worker's program is down is there still"
    );
}

#[test]
fn only_what_says_that_nobody_is_there_is_silence() {
    for (kind, says) in [
        (ErrorKind::ConnectionRefused, There::Refuses),
        (ErrorKind::ConnectionReset, There::Refuses),
        (ErrorKind::TimedOut, There::Silent),
        (ErrorKind::HostUnreachable, There::Silent),
        (ErrorKind::NetworkUnreachable, There::Silent),
        (ErrorKind::PermissionDenied, There::Unknown),
        (ErrorKind::AddrNotAvailable, There::Unknown),
        (ErrorKind::Other, There::Unknown),
    ] {
        assert_eq!(refused_with(kind), says, "{kind}");
    }
}

#[tokio::test]
async fn an_address_nobody_can_look_up_is_no_silence() {
    assert_eq!(there("no such name", 1).await, There::Unknown);
}
