//! Opt-in synchronous post-SHA-1, pre-commit piece verification hook.

use librqbit_core::{hash_id::Id20, lengths::ValidPieceIndex};

use crate::{
    storage::TorrentStorage,
    torrent_state::{ManagedTorrentShared, TorrentMetadata},
};

/// Error returned by a [`PieceVerifier`] when verifying a piece.
#[derive(thiserror::Error, Debug)]
pub enum PieceVerificationError {
    /// The piece failed custom integrity or policy verification.
    ///
    /// Treated as a recoverable failure, identically to a SHA-1 hash mismatch:
    /// the piece is not committed or announced, is marked failed for re-download,
    /// and the peer that supplied it is disconnected.
    #[error("piece verification rejected: {reason}")]
    Rejected { reason: String },

    /// A fatal verification or I/O error occurred (for example, storage read failure
    /// or unrecoverable verifier state).
    ///
    /// Propagated as a fatal torrent error rather than a per-piece retry.
    #[error("fatal piece verification error: {0}")]
    Fatal(#[source] Box<dyn std::error::Error + Send + Sync + 'static>),
}

impl PieceVerificationError {
    /// Create a recoverable rejection error with the given reason.
    pub fn rejected(reason: impl Into<String>) -> Self {
        Self::Rejected {
            reason: reason.into(),
        }
    }

    /// Create a fatal verification error from an underlying error value.
    pub fn fatal(err: impl std::error::Error + Send + Sync + 'static) -> Self {
        Self::Fatal(Box::new(err))
    }
}

impl From<std::io::Error> for PieceVerificationError {
    fn from(err: std::io::Error) -> Self {
        Self::Fatal(Box::new(err))
    }
}

/// Borrowed, zero-allocation context passed to [`PieceVerifier::verify_piece`].
pub struct PieceVerificationContext<'a> {
    shared: &'a ManagedTorrentShared,
    metadata: &'a TorrentMetadata,
    storage: &'a dyn TorrentStorage,
    piece_index: ValidPieceIndex,
}

impl<'a> PieceVerificationContext<'a> {
    pub(crate) fn new(
        shared: &'a ManagedTorrentShared,
        metadata: &'a TorrentMetadata,
        storage: &'a dyn TorrentStorage,
        piece_index: ValidPieceIndex,
    ) -> Self {
        Self {
            shared,
            metadata,
            storage,
            piece_index,
        }
    }

    /// Index of the piece being verified.
    pub fn piece_index(&self) -> ValidPieceIndex {
        self.piece_index
    }

    /// Length of the piece in bytes.
    pub fn piece_length(&self) -> u32 {
        self.metadata.lengths().piece_length(self.piece_index)
    }

    /// Info hash of the torrent.
    pub fn info_hash(&self) -> Id20 {
        self.shared.info_hash
    }

    /// Shared static metadata/configuration for the torrent.
    pub fn shared(&self) -> &ManagedTorrentShared {
        self.shared
    }

    /// Parsed torrent metadata (info dictionary, lengths, file layout).
    pub fn metadata(&self) -> &TorrentMetadata {
        self.metadata
    }

    /// Direct read access to the underlying torrent storage backend.
    pub fn storage(&self) -> &dyn TorrentStorage {
        self.storage
    }

    /// Read the full piece into `buf`, handling multi-file boundaries and BEP 47 padding files.
    ///
    /// Returns [`std::io::ErrorKind::InvalidInput`] if `buf.len() < self.piece_length() as usize`.
    pub fn read_piece(&self, buf: &mut [u8]) -> std::io::Result<()> {
        let piece_len = self.piece_length() as usize;
        if buf.len() < piece_len {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!(
                    "buffer too small for piece {}: got {} bytes, need at least {piece_len}",
                    self.piece_index,
                    buf.len()
                ),
            ));
        }

        let mut absolute_offset = self.metadata.lengths().piece_offset(self.piece_index);
        let mut out = &mut buf[..piece_len];

        for (file_idx, fi) in self.metadata.file_infos.iter().enumerate() {
            let file_len = fi.len;
            if absolute_offset >= file_len {
                absolute_offset -= file_len;
                continue;
            }
            let file_remaining_len = file_len - absolute_offset;
            let to_read: usize = std::cmp::min(file_remaining_len, out.len() as u64)
                .try_into()
                .expect("bounded by out.len()");

            if fi.attrs.padding {
                out[..to_read].fill(0);
            } else {
                self.storage
                    .pread_exact(file_idx, absolute_offset, &mut out[..to_read])
                    .map_err(|e| {
                        std::io::Error::other(format!(
                            "error reading {to_read} bytes from file {file_idx} ({:?}): {e:#}",
                            fi.relative_filename
                        ))
                    })?;
            }

            out = &mut out[to_read..];
            if out.is_empty() {
                break;
            }
            absolute_offset = 0;
        }

        if !out.is_empty() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                format!(
                    "piece {} truncated: {} bytes remaining after all files",
                    self.piece_index,
                    out.len()
                ),
            ));
        }

        Ok(())
    }

    /// Convenience helper that allocates a `Vec<u8>` of length `self.piece_length()` and reads the piece.
    pub fn read_piece_to_vec(&self) -> std::io::Result<Vec<u8>> {
        let mut buf = vec![0u8; self.piece_length() as usize];
        self.read_piece(&mut buf)?;
        Ok(buf)
    }
}

/// Opt-in synchronous hook run after SHA-1 verification succeeds and before a piece
/// is committed as `have` or announced to peers.
///
/// This hook is invoked on blocking worker threads during both live piece downloads
/// and initial/fastresume disk checks.
pub trait PieceVerifier: Send + Sync {
    /// Verify the piece described by `ctx`.
    ///
    /// Return `Ok(())` to accept the piece, `Err(PieceVerificationError::Rejected { .. })`
    /// to reject it (treated identically to a SHA-1 mismatch), or
    /// `Err(PieceVerificationError::Fatal(..))` to fail the torrent fatally.
    fn verify_piece(
        &self,
        ctx: &PieceVerificationContext<'_>,
    ) -> Result<(), PieceVerificationError>;
}
