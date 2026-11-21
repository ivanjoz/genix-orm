module github.com/ivanjoz/genix-orm/db

go 1.27

toolchain go1.27.0

require (
	github.com/ivanjoz/genix-orm/dataframe v0.0.0
	github.com/ivanjoz/genix-orm/utils v0.0.0
	github.com/viant/xunsafe v0.11.0
)

require github.com/ivanjoz/colbin v0.11.0 // indirect

replace github.com/ivanjoz/genix-orm/utils => ../utils

replace github.com/ivanjoz/genix-orm/dataframe => ../dataframe
