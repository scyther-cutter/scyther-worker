package domain

import "fmt"

type ErrorCode string

const (
	CodeInvalidMedia   ErrorCode = "INVALID_MEDIA"
	CodeTooLong        ErrorCode = "TOO_LONG"
	CodeTooLarge       ErrorCode = "TOO_LARGE"
	CodeSourceNotFound ErrorCode = "SOURCE_NOT_FOUND"
	CodeFFmpeg         ErrorCode = "FFMPEG_ERROR"
	CodeStorage        ErrorCode = "STORAGE_ERROR"
)

var userMessages = map[ErrorCode]string{
	CodeInvalidMedia:   "O arquivo enviado não é um vídeo válido.",
	CodeTooLong:        "O vídeo é mais longo do que o permitido.",
	CodeTooLarge:       "O vídeo é maior do que o tamanho permitido.",
	CodeSourceNotFound: "O vídeo original não está mais disponível.",
	CodeFFmpeg:         "Não foi possível extrair os frames do vídeo.",
	CodeStorage:        "Houve uma falha ao ler ou gravar os arquivos do vídeo.",
}

type ProcessingError struct {
	Code ErrorCode
	Err  error
}

func NewProcessingError(code ErrorCode, cause error) *ProcessingError {
	return &ProcessingError{Code: code, Err: cause}
}

func (e *ProcessingError) Error() string {
	if e.Err == nil {
		return string(e.Code)
	}
	return fmt.Sprintf("%s: %v", e.Code, e.Err)
}

func (e *ProcessingError) Unwrap() error { return e.Err }

func (e *ProcessingError) Retryable() bool {
	return e.Code == CodeFFmpeg || e.Code == CodeStorage
}

func (e *ProcessingError) UserMessage() string {
	return userMessages[e.Code]
}
