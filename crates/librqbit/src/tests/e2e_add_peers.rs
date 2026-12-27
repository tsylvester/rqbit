use std::{
    net::{Ipv4Addr, SocketAddr},
    time::Duration,
};

use tokio::time::timeout;

use crate::Error;

use super::fake_peer::{ClientOpts, SeederOpts, run, start_client, start_seeder};

#[tokio::test(flavor = "multi_thread")]
async fn test_add_peer_if_not_seen_queues_and_deduplicates() -> anyhow::Result<()> {
    run(async {
        let seed = start_seeder(SeederOpts::default()).await?;
        let client = start_client(&seed, ClientOpts::default()).await?;

        let live = client.handle.live().expect("client torrent should be live");
        assert!(client.handle.add_peer_if_not_seen(seed.addr())?);
        assert!(!client.handle.add_peer_if_not_seen(seed.addr())?);
        assert!(!live.add_peer_if_not_seen(seed.addr())?);

        timeout(
            Duration::from_secs(20),
            client.handle.wait_until_completed(),
        )
        .await??;
        Ok(())
    })
    .await
}

#[tokio::test(flavor = "multi_thread")]
async fn test_add_peers_deduplicates_and_errors_when_not_live() -> anyhow::Result<()> {
    run(async {
        let seed = start_seeder(SeederOpts::default()).await?;
        let client = start_client(&seed, ClientOpts::default()).await?;

        let addr1 = SocketAddr::from((Ipv4Addr::LOCALHOST, 1));
        let addr2 = SocketAddr::from((Ipv4Addr::LOCALHOST, 2));
        let addr3 = SocketAddr::from((Ipv4Addr::LOCALHOST, 3));
        let addr4 = SocketAddr::from((Ipv4Addr::LOCALHOST, 4));

        assert_eq!(client.handle.add_peers([addr1, addr2, addr1])?, 2);
        assert_eq!(client.handle.add_peers([addr2, addr3])?, 1);

        client.session.pause(&client.handle).await?;

        assert!(matches!(
            client.handle.add_peer_if_not_seen(addr4),
            Err(Error::TorrentIsNotLive)
        ));
        assert!(matches!(
            client.handle.add_peers([addr4]),
            Err(Error::TorrentIsNotLive)
        ));
        Ok(())
    })
    .await
}
