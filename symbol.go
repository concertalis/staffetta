package staffetta

import (
	"net/url"
	"reflect"
	"runtime"
	"strings"
)

// symbolNameFromFunction reads the symbol spelling of a registered function
// without calling it. Anonymous functions return an empty string.
func symbolNameFromFunction(fn any) string {
	value := reflect.ValueOf(fn)
	if !value.IsValid() || value.Kind() != reflect.Func || value.IsNil() {
		return ""
	}
	return symbolNameFromPC(value.Pointer())
}

func symbolNameFromPC(pc uintptr) string {
	if pc == 0 {
		return ""
	}
	function := runtime.FuncForPC(pc)
	if function == nil {
		return ""
	}
	return symbolNameFromRuntime(function.Name())
}

// symbolNameFromRuntime turns a runtime function name into the symbol spelling
// the intelligence analyzer uses after "symbol:": import path, receiver type
// when present, then function. Anonymous functions have no stable name and
// return empty. Escaped characters in the import path are decoded.
func symbolNameFromRuntime(runtimeName string) string {
	if runtimeName == "" {
		return ""
	}
	slash := strings.LastIndexByte(runtimeName, '/')
	rest := runtimeName[slash+1:]
	dot := strings.IndexByte(rest, '.')
	if dot <= 0 || dot == len(rest)-1 {
		return ""
	}
	encodedPath := runtimeName[:slash+1] + rest[:dot]
	symbol := rest[dot+1:]
	importPath, err := url.PathUnescape(encodedPath)
	if err != nil {
		importPath = encodedPath
	}
	receiver, function := parseRuntimeSymbol(symbol)
	if function == "" {
		return ""
	}
	if receiver == "" {
		return importPath + "." + function
	}
	return importPath + "." + receiver + "." + function
}

func parseRuntimeSymbol(symbol string) (string, string) {
	symbol = strings.TrimSuffix(symbol, "-fm")
	if strings.HasPrefix(symbol, "(*") {
		closeParen := strings.IndexByte(symbol, ')')
		if closeParen <= 2 || closeParen+1 >= len(symbol) || symbol[closeParen+1] != '.' {
			return "", ""
		}
		receiver := stripBracketGroups(symbol[2:closeParen])
		function := stripBracketGroups(symbol[closeParen+2:])
		if isAnonymousName(receiver) || isAnonymousName(function) {
			return "", ""
		}
		return receiver, function
	}
	bracket := strings.IndexByte(symbol, '[')
	dot := strings.IndexByte(symbol, '.')
	if dot > 0 && (bracket == -1 || dot < bracket) {
		receiver := stripBracketGroups(symbol[:dot])
		function := stripBracketGroups(symbol[dot+1:])
		if isAnonymousName(receiver) || isAnonymousName(function) {
			return "", ""
		}
		return receiver, function
	}
	function := stripBracketGroups(symbol)
	if isAnonymousName(function) {
		return "", ""
	}
	return "", function
}

func stripBracketGroups(name string) string {
	var builder strings.Builder
	depth := 0
	for index := range len(name) {
		switch name[index] {
		case '[':
			depth++
		case ']':
			if depth > 0 {
				depth--
			}
		default:
			if depth == 0 {
				builder.WriteByte(name[index])
			}
		}
	}
	return builder.String()
}

func isAnonymousName(name string) bool {
	for part := range strings.SplitSeq(name, ".") {
		if len(part) <= len("func") || !strings.HasPrefix(part, "func") {
			continue
		}
		digits := true
		for index := len("func"); index < len(part); index++ {
			if part[index] < '0' || part[index] > '9' {
				digits = false
				break
			}
		}
		if digits {
			return true
		}
	}
	return false
}
