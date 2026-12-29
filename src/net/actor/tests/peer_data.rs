use super::*;

/// 3 endpoints with no relay and no address lookup but the one of the gossip, and which of them
/// carry addresses. The second and the third join the first, which passes on what the third tells
/// it. Returns how the dial of the second to the third ended.
async fn dial_after_a_forwarded_join(
    [first_carries, second_carries, third_carries]: [bool; 3],
) -> Result<bool> {
    let rng = &mut rand::rngs::ChaCha12Rng::seed_from_u64(1);

    async fn spawn(
        rng: &mut impl CryptoRng,
        carry: bool,
    ) -> Result<(Router, Gossip, GossipSender, GossipReceiver)> {
        let ep = Endpoint::builder(presets::Minimal)
            .secret_key(SecretKey::from_bytes(&rng.random()))
            .bind()
            .await?;
        let gossip = Gossip::builder().peer_data(carry).spawn(ep.clone());
        let router = Router::builder(ep).accept(ALPN, gossip.clone()).spawn();
        let topic = gossip.subscribe(TopicId::from([0u8; 32]), vec![]).await?;
        let (sender, receiver) = topic.split();
        Ok((router, gossip, sender, receiver))
    }

    let (r1, _g1, _tx1, _rx1) = spawn(rng, first_carries).await?;
    let (r2, g2, tx2, mut rx2) = spawn(rng, second_carries).await?;
    let (r3, _g3, tx3, mut rx3) = spawn(rng, third_carries).await?;
    let first = r1.endpoint().id();
    let lookup = MemoryLookup::new();
    lookup.add_endpoint_info(r1.endpoint().addr());
    for router in [&r2, &r3] {
        router.endpoint().address_lookup()?.add(lookup.clone());
    }
    tx2.join_peers(vec![first]).await?;
    timeout(Duration::from_secs(3), rx2.joined())
        .await
        .std_context("wait rx2 join")??;
    tx3.join_peers(vec![first]).await?;
    timeout(Duration::from_secs(3), rx3.joined())
        .await
        .std_context("wait rx3 join")??;

    let metrics = g2.metrics();
    // The first dial of the second endpoint went to the first one.
    let linked = timeout(Duration::from_secs(3), async {
        loop {
            if metrics.actor_tick_dialer_success.get() == 2 {
                break true;
            }
            if metrics.actor_tick_dialer_failure.get() > 0 {
                break false;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .std_context("wait for the dial to the third endpoint")?;
    tokio::try_join!(r1.shutdown(), r2.shutdown(), r3.shutdown())
        .std_context("shutdown routers")?;
    Ok(linked)
}

#[tokio::test]
#[traced_test]
async fn a_gossip_without_peer_data_tells_takes_and_passes_on_no_address() -> Result {
    assert!(
        dial_after_a_forwarded_join([true, true, true]).await?,
        "the address came with the join"
    );
    assert!(
        !dial_after_a_forwarded_join([true, false, true]).await?,
        "the second endpoint took the address of the third"
    );
    assert!(
        !dial_after_a_forwarded_join([true, true, false]).await?,
        "the third endpoint told its address"
    );
    assert!(
        !dial_after_a_forwarded_join([false, true, true]).await?,
        "the first endpoint passed the address of the third on"
    );
    Ok(())
}
