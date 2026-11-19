package record 

type Record struct {
	timestamp Time 
	key []byte
	value []byte 
	keySize int64
	valueSize int64 
	CRC uint32 
	Type bool
}