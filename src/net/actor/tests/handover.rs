//! The queue of a peer goes to another live connection when the one that writes it ends.

use super::*;

/// Closes `writer`, and lets the actor handle the end of its task.
async fn close_writer(actor: &mut Actor, writer: Connection) -> Result {
    writer.close(7u32.into(), b"closed by the test");
    loop {
        let (peer, conn, res) = timeout(Duration::from_secs(5), actor.connection_tasks.join_next())
            .await
            .std_context("no task ended")?
            .std_context("no task")?
            .anyerr()?;
        let found = conn.stable_id() == writer.stable_id();
        actor.on_conn_task_finished(peer, conn, res);
        if found {
            return Ok(());
        }
    }
}

#[tokio::test]
#[traced_test]
async fn a_queued_message_goes_to_the_other_connection() -> Result {
    let pair = TestPair::new(1).await?;
    let (old, peer_old) = pair.connect_back().await?;
    let (new, _peer_new) = pair.connect_back().await?;
    let peer_id = pair.ep2.id();
    let topic: TopicId = blake3::hash(b"broken writer").into();
    let mut actor = t_actor().await?;
    actor.add_connection(old);
    actor.add_connection(new.clone());
    // No await from here to the close: the writer does not run before it.
    push_active(&actor, peer_id, join_message(topic, 1));

    close_writer(&mut actor, new).await?;

    let got = timeout(Duration::from_secs(5), read_next_message(&peer_old)).await;
    assert!(
        matches!(got, Ok(Ok(_))),
        "the queued message did not reach the live connection: {:?}",
        send_state(&actor, peer_id)
    );
    Ok(())
}

#[tokio::test]
#[traced_test]
async fn a_neighbor_stays_when_1_of_2_connections_closes() -> Result {
    let pair = TestPair::new(2).await?;
    let (old, _peer_old) = pair.connect_back().await?;
    let (new, _peer_new) = pair.connect_back().await?;
    let peer_id = pair.ep2.id();
    let topic: TopicId = blake3::hash(b"crossed").into();
    let mut actor = t_actor().await?;
    actor.handle_in_event(
        InEvent::Command(topic, ProtoCommand::Join(vec![])),
        Instant::now(),
    );
    actor.add_connection(old);
    actor.add_connection(new.clone());
    let message = TopicMessage::Swarm(proto::hyparview::Message::test_neighbor());
    actor.handle_in_event(
        InEvent::RecvMessage(peer_id, ProtoMessage { topic, message }),
        Instant::now(),
    );
    assert!(actor.joined(&topic), "no neighbor to start with");

    close_writer(&mut actor, new).await?;

    assert!(actor.joined(&topic), "the neighbor went down");
    Ok(())
}

/// A peer that restarts dials again. Its new connection writes at once, the old one is not waited for.
#[tokio::test]
#[traced_test]
async fn a_new_connection_of_a_peer_writes_at_once() -> Result {
    let pair = TestPair::new(3).await?;
    let (old, _peer_old) = pair.connect_back().await?;
    let (new, peer_new) = pair.connect_back().await?;
    let peer_id = pair.ep2.id();
    let topic: TopicId = blake3::hash(b"restarted peer").into();
    let mut actor = t_actor().await?;
    actor.add_connection(old);
    actor.add_connection(new.clone());
    assert_eq!(
        send_state(&actor, peer_id),
        Some((Some(new.stable_id()), false))
    );

    push_active(&actor, peer_id, join_message(topic, 1));

    timeout(Duration::from_secs(5), read_next_message(&peer_new))
        .await
        .std_context("the message did not go out on the new connection")??;
    Ok(())
}
