package file 

import (
	"os"
)

type Log struct {
	file *os.file 
	nextOffset int 
}

func Open() (*Log, error){
    file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o644)
    if err != nil {
        return nil, err
    }

	 st, err := f.Stat()
    if err != nil {
        f.Close()
        return nil, err
    }
    return &Log{f: f, size: st.Size()}, nil
}

func (l *Log)Append(record *Record) (int, error) {
	buf := record.Encode()
	st := l.nextOffset 

	if _, err := l.file.Write(buf); err != nil {
		return 0, err
	}

	l.nextOffset += len(buf)
	return st, nil
} 

