//! The types of [`GossipSender::send_room`] can be named outside the crate.
#![cfg(feature = "net")]

use iroh_gossip::{GossipSender, GossipTopic, SendRoom, SendRoomWatch};

#[test]
fn the_send_room_types_can_be_named() {
    let _of_a_sender: fn(&GossipSender) -> SendRoomWatch = GossipSender::send_room;
    let _of_a_topic: fn(&GossipTopic) -> SendRoomWatch = GossipTopic::send_room;
    let _current: fn(&mut SendRoomWatch) -> SendRoom = SendRoomWatch::current;
}
