package storage

import "encoding/binary"

// MetaPage is page 0 of every data file. Layout after the common header:
//
//	[16:24] magic "BRICKDB2"
//	[24:40] database UUID (also stored in the WAL header)
//	[40:48] checkpoint LSN: the LSN at which the last checkpoint started a
//	        fresh, empty log. Every page LSN in the file is below it.
//
// The meta page is written only by bootstrap and by checkpoints (unlogged:
// redo never touches it).
const (
	MetaPage  PageID = 0
	metaMagic        = "BRICKDB2"
)

// InitMeta formats p as a meta page for a new database.
func InitMeta(p []byte, uuid [16]byte) {
	clear(p)
	SetPageType(p, TypeMeta)
	copy(p[16:24], metaMagic)
	copy(p[24:40], uuid[:])
}

// IsMeta reports whether p carries the meta-page magic.
func IsMeta(p []byte) bool { return string(p[16:24]) == metaMagic }

// MetaUUID returns the database UUID.
func MetaUUID(p []byte) [16]byte {
	var u [16]byte
	copy(u[:], p[24:40])
	return u
}

// MetaCheckpointLSN returns the LSN recorded by the last checkpoint.
func MetaCheckpointLSN(p []byte) uint64 { return binary.LittleEndian.Uint64(p[40:]) }

// SetMetaCheckpointLSN records the LSN at which a checkpoint truncated the log.
func SetMetaCheckpointLSN(p []byte, lsn uint64) { binary.LittleEndian.PutUint64(p[40:], lsn) }
