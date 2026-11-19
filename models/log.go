package log 

type Log struct {
	file *os.file 
	nextOffset int64 
}