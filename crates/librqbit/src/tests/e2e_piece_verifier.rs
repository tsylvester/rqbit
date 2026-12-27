use std::{
    collections::HashSet,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use tempfile::TempDir;
use tokio::time::timeout;

use crate::{
    AddTorrent, AddTorrentOptions, ConnectionOptions, CreateTorrentOptions,
    PieceVerificationContext, PieceVerificationError, PieceVerifier, Session, SessionOptions,
    SessionPersistenceConfig, create_torrent, spawn_utils::BlockingSpawner,
};

use super::fake_peer::{
    ClientOpts, FakePeer, PIECE_LEN, PIECES, Recv, SeederOpts, Wire, loopback_listener, peer_id,
    run, start_client, start_seeder,
};
use super::test_util::create_default_random_dir_with_torrents;

struct RecordingVerifier {
    expected_content: Vec<u8>,
    reject_piece: Option<u32>,
    reject_all: AtomicBool,
    calls: AtomicUsize,
}

impl RecordingVerifier {
    fn accepting(expected_content: Vec<u8>) -> Self {
        Self {
            expected_content,
            reject_piece: None,
            reject_all: AtomicBool::new(false),
            calls: AtomicUsize::new(0),
        }
    }

    fn rejecting_piece(expected_content: Vec<u8>, piece: u32) -> Self {
        Self {
            expected_content,
            reject_piece: Some(piece),
            reject_all: AtomicBool::new(false),
            calls: AtomicUsize::new(0),
        }
    }

    fn rejecting_all(expected_content: Vec<u8>) -> Self {
        Self {
            expected_content,
            reject_piece: None,
            reject_all: AtomicBool::new(true),
            calls: AtomicUsize::new(0),
        }
    }
}

impl PieceVerifier for RecordingVerifier {
    fn verify_piece(
        &self,
        ctx: &PieceVerificationContext<'_>,
    ) -> Result<(), PieceVerificationError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let piece_idx = ctx.piece_index().get();
        let data = ctx.read_piece_to_vec()?;
        assert_eq!(data.len(), ctx.piece_length() as usize);

        if !self.expected_content.is_empty() {
            let start = usize::try_from(ctx.metadata().lengths().piece_offset(ctx.piece_index()))
                .expect("piece offset fits in usize");
            let end = start + data.len();
            assert_eq!(data.as_slice(), &self.expected_content[start..end]);
        }

        if self.reject_all.load(Ordering::SeqCst) || self.reject_piece == Some(piece_idx) {
            return Err(PieceVerificationError::rejected(format!(
                "rejected piece {piece_idx}"
            )));
        }

        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_piece_verifier_none_default_unchanged() -> anyhow::Result<()> {
    run(async {
        let seed = start_seeder(SeederOpts::default()).await?;
        let client = start_client(
            &seed,
            ClientOpts {
                initial_peers: vec![seed.addr()],
                ..Default::default()
            },
        )
        .await?;

        timeout(
            Duration::from_secs(20),
            client.handle.wait_until_completed(),
        )
        .await??;

        let live = client.handle.live().expect("client should be live");
        assert_eq!(
            live.stats_snapshot().downloaded_and_checked_pieces,
            u64::from(PIECES)
        );
        Ok(())
    })
    .await
}

#[tokio::test(flavor = "multi_thread")]
async fn test_piece_verifier_accepts_commits_and_broadcasts_have() -> anyhow::Result<()> {
    run(async {
        let seed = start_seeder(SeederOpts::default()).await?;
        let verifier = Arc::new(RecordingVerifier::accepting(seed.content.clone()));

        let dir = TempDir::with_prefix("rqbit_verifier_accept")?;
        let session = Session::new_with_opts(
            dir.path().into(),
            SessionOptions {
                dht: None,
                persistence: None,
                listen: Some(loopback_listener()),
                connect: Some(ConnectionOptions::default()),
                ipv4_only: true,
                disable_local_service_discovery: true,
                default_piece_verifier: Some(verifier.clone()),
                ..Default::default()
            },
        )
        .await?;

        let handle = session
            .add_torrent(
                AddTorrent::from_bytes(seed.torrent_bytes.clone()),
                Some(AddTorrentOptions {
                    paused: false,
                    ..Default::default()
                }),
            )
            .await?
            .into_handle()
            .expect("into_handle");
        handle.wait_until_initialized().await?;

        let mut peer = FakePeer::connect(
            session.listen_addr().expect("listen addr"),
            seed.info_hash,
            &peer_id(b"-VR0001-"),
        )
        .await?;
        peer.bitfield(&[0b1100_0000]).await?;
        peer.unchoke().await?;

        let mut haves = HashSet::new();
        let deadline = Instant::now() + Duration::from_secs(20);
        while haves.len() < 2 {
            let left = deadline.saturating_duration_since(Instant::now());
            match peer.recv(left).await {
                Recv::Msg(Wire::Request(piece, begin, len)) => {
                    peer.piece(piece, begin, seed.block(piece, begin, len))
                        .await?;
                }
                Recv::Msg(Wire::Have(piece)) => {
                    haves.insert(piece);
                }
                Recv::Msg(_) => {}
                Recv::Timeout | Recv::Closed => break,
            }
        }

        assert_eq!(haves, HashSet::from([0, 1]));
        assert_eq!(verifier.calls.load(Ordering::SeqCst), 2);
        let live = handle.live().expect("torrent should be live");
        assert_eq!(live.stats_snapshot().downloaded_and_checked_pieces, 2);
        Ok(())
    })
    .await
}

#[tokio::test(flavor = "multi_thread")]
async fn test_piece_verifier_rejects_prevents_commit_and_disconnects_peer() -> anyhow::Result<()> {
    run(async {
        let seed = start_seeder(SeederOpts::default()).await?;
        let verifier = Arc::new(RecordingVerifier::rejecting_all(seed.content.clone()));

        let dir = TempDir::with_prefix("rqbit_verifier_reject")?;
        let session = Session::new_with_opts(
            dir.path().into(),
            SessionOptions {
                dht: None,
                persistence: None,
                listen: Some(loopback_listener()),
                connect: Some(ConnectionOptions::default()),
                ipv4_only: true,
                disable_local_service_discovery: true,
                ..Default::default()
            },
        )
        .await?;

        let handle = session
            .add_torrent(
                AddTorrent::from_bytes(seed.torrent_bytes.clone()),
                Some(AddTorrentOptions {
                    paused: false,
                    piece_verifier: Some(verifier.clone()),
                    ..Default::default()
                }),
            )
            .await?
            .into_handle()
            .expect("into_handle");
        handle.wait_until_initialized().await?;

        let listen_addr = session.listen_addr().expect("listen addr");
        let mut bad_peer =
            FakePeer::connect(listen_addr, seed.info_hash, &peer_id(b"-VR0002-")).await?;
        bad_peer.bitfield(&[0b1000_0000]).await?;
        bad_peer.unchoke().await?;

        let mut saw_have = false;
        let mut closed = false;
        let deadline = Instant::now() + Duration::from_secs(20);
        while Instant::now() < deadline {
            let left = deadline.saturating_duration_since(Instant::now());
            match bad_peer.recv(left).await {
                Recv::Msg(Wire::Request(piece, begin, len)) => {
                    bad_peer
                        .piece(piece, begin, seed.block(piece, begin, len))
                        .await?;
                }
                Recv::Msg(Wire::Have(_)) => {
                    saw_have = true;
                    break;
                }
                Recv::Msg(_) => {}
                Recv::Closed => {
                    closed = true;
                    break;
                }
                Recv::Timeout => break,
            }
        }

        assert!(
            closed,
            "peer should be disconnected after verifier rejection"
        );
        assert!(!saw_have, "HAVE must not be broadcast for a rejected piece");
        assert_eq!(verifier.calls.load(Ordering::SeqCst), 1);

        let live = handle.live().expect("torrent should still be live");
        assert_eq!(live.stats_snapshot().downloaded_and_checked_pieces, 0);
        assert_eq!(live.get_hns().expect("hns").have_bytes, 0);

        // Now allow pieces and verify piece 0 was requeued and can be downloaded from a new peer.
        verifier.reject_all.store(false, Ordering::SeqCst);
        let mut good_peer =
            FakePeer::connect(listen_addr, seed.info_hash, &peer_id(b"-VR0003-")).await?;
        good_peer.bitfield(&[0b1000_0000]).await?;
        good_peer.unchoke().await?;

        let mut saw_have_0 = false;
        let deadline = Instant::now() + Duration::from_secs(20);
        while !saw_have_0 && Instant::now() < deadline {
            let left = deadline.saturating_duration_since(Instant::now());
            match good_peer.recv(left).await {
                Recv::Msg(Wire::Request(piece, begin, len)) => {
                    good_peer
                        .piece(piece, begin, seed.block(piece, begin, len))
                        .await?;
                }
                Recv::Msg(Wire::Have(0)) => {
                    saw_have_0 = true;
                }
                Recv::Msg(_) => {}
                Recv::Timeout | Recv::Closed => break,
            }
        }

        assert!(
            saw_have_0,
            "requeued piece 0 should complete and broadcast HAVE"
        );
        assert_eq!(live.stats_snapshot().downloaded_and_checked_pieces, 1);
        Ok(())
    })
    .await
}

#[tokio::test(flavor = "multi_thread")]
async fn test_piece_verifier_initial_check_and_fastresume_reject() -> anyhow::Result<()> {
    run(async {
        let data_dir = create_default_random_dir_with_torrents(
            1,
            (PIECE_LEN * PIECES) as usize,
            Some("rqbit_verifier_init"),
        );
        let content = std::fs::read(data_dir.path().join("0.data"))?;
        let created = create_torrent(
            data_dir.path(),
            CreateTorrentOptions {
                piece_length: Some(PIECE_LEN),
                ..Default::default()
            },
            &BlockingSpawner::new(1),
        )
        .await?;
        let torrent_bytes = created.as_bytes()?;

        // 1. Initial check with a verifier rejecting piece 1 must leave piece 1 needed.
        let reject_one = Arc::new(RecordingVerifier::rejecting_piece(content.clone(), 1));
        let session = Session::new_with_opts(
            data_dir.path().into(),
            SessionOptions {
                dht: None,
                persistence: None,
                ipv4_only: true,
                disable_local_service_discovery: true,
                ..Default::default()
            },
        )
        .await?;

        let handle = session
            .add_torrent(
                AddTorrent::from_bytes(torrent_bytes.clone()),
                Some(AddTorrentOptions {
                    paused: true,
                    overwrite: true,
                    output_folder: Some(data_dir.path().to_str().unwrap().to_owned()),
                    piece_verifier: Some(reject_one.clone()),
                    ..Default::default()
                }),
            )
            .await?
            .into_handle()
            .expect("into_handle");
        handle.wait_until_initialized().await?;

        let stats = handle.stats();
        assert_eq!(stats.progress_bytes, u64::from(PIECE_LEN * (PIECES - 1)));
        assert_eq!(reject_one.calls.load(Ordering::SeqCst), PIECES as usize);
        session.stop().await;

        // 2. Fastresume check: first persist a valid bitfield without a verifier,
        // then restart with fastresume=true and a verifier rejecting all pieces.
        let persist_dir = TempDir::with_prefix("rqbit_verifier_fastresume")?;
        {
            let s1 = Session::new_with_opts(
                data_dir.path().into(),
                SessionOptions {
                    dht: None,
                    fastresume: true,
                    persistence: Some(SessionPersistenceConfig::Json {
                        folder: Some(persist_dir.path().to_owned()),
                    }),
                    ipv4_only: true,
                    disable_local_service_discovery: true,
                    ..Default::default()
                },
            )
            .await?;

            let h1 = s1
                .add_torrent(
                    AddTorrent::from_bytes(torrent_bytes.clone()),
                    Some(AddTorrentOptions {
                        paused: true,
                        overwrite: true,
                        output_folder: Some(data_dir.path().to_str().unwrap().to_owned()),
                        ..Default::default()
                    }),
                )
                .await?
                .into_handle()
                .expect("into_handle");
            h1.wait_until_initialized().await?;
            assert_eq!(h1.stats().progress_bytes, u64::from(PIECE_LEN * PIECES));
            s1.stop().await;
        }

        {
            let reject_all = Arc::new(RecordingVerifier::rejecting_all(content));
            let s2 = Session::new_with_opts(
                data_dir.path().into(),
                SessionOptions {
                    dht: None,
                    fastresume: true,
                    persistence: Some(SessionPersistenceConfig::Json {
                        folder: Some(persist_dir.path().to_owned()),
                    }),
                    ipv4_only: true,
                    disable_local_service_discovery: true,
                    default_piece_verifier: Some(reject_all.clone()),
                    ..Default::default()
                },
            )
            .await?;

            let h2 = s2
                .get(crate::api::TorrentIdOrHash::Id(0))
                .expect("restored torrent should exist");
            h2.wait_until_initialized().await?;
            assert_eq!(
                h2.stats().progress_bytes,
                0,
                "fastresume rejection must invalidate cached bitfield and re-check all pieces"
            );
            assert!(
                reject_all.calls.load(Ordering::SeqCst) >= PIECES as usize,
                "verifier must run on fastresume validation and full initial check"
            );
            s2.stop().await;
        }

        Ok(())
    })
    .await
}
