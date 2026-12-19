//! The error type of the crate.

/// An error of [`Gossip`] and of the topic handles, such as [`GossipTopic`].
///
/// [`Gossip`]: crate::Gossip
/// [`GossipTopic`]: crate::GossipTopic
#[n0_error::stack_error(derive, add_meta)]
#[non_exhaustive]
pub enum Error {
    /// The gossip actor stopped.
    ///
    /// The actor stops after [`Gossip::shutdown`], and when the last clone of
    /// [`Gossip`] drops.
    ///
    /// [`Gossip`]: crate::Gossip
    /// [`Gossip::shutdown`]: crate::Gossip::shutdown
    #[error("the gossip actor stopped")]
    Closed,
    /// The message content is over the limit, see [`GossipSender::max_content_size`].
    ///
    /// [`GossipSender::max_content_size`]: crate::GossipSender::max_content_size
    #[error("message of {size} bytes is over the limit of {max_content} bytes")]
    TooLarge {
        /// The size of the content.
        size: usize,
        /// The largest content that a broadcast takes.
        max_content: usize,
    },
    /// The topic is lazy-only: it takes no broadcast, see [`JoinOptions::lazy_only`].
    ///
    /// [`JoinOptions::lazy_only`]: crate::JoinOptions::lazy_only
    #[error("a lazy-only topic takes no broadcast")]
    LazyOnlyBroadcast,
    /// The node has the topic with another mode already, see [`JoinOptions::lazy_only`].
    ///
    /// Drop all handles of the topic, then subscribe again to change the mode. The topic ends
    /// after the last drop, but not at once: if this error comes right after the drop, retry
    /// after the topic ended.
    ///
    /// [`JoinOptions::lazy_only`]: crate::JoinOptions::lazy_only
    #[error("the topic is open with lazy_only = {lazy_only}")]
    TopicMode {
        /// The mode of the topic that the node has.
        lazy_only: bool,
    },
}
