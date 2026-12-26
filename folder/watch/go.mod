module github.com/svanichkin/yggsync/folder/watch

go 1.27

require (
	github.com/fsnotify/fsnotify v1.9.0
	github.com/svanichkin/yggsync v0.0.11
)

require (
	golang.org/x/sys v0.51.0 // indirect
	golang.org/x/text v0.45.0 // indirect
)

replace github.com/svanichkin/yggsync => ../../
