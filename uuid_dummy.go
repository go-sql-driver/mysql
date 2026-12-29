// Go MySQL Driver - A MySQL-Driver for Go's database/sql package
//
// Copyright 2026 The Go-MySQL-Driver Authors. All rights reserved.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at http://mozilla.org/MPL/2.0/.

//go:build !go1.27

package mysql

import "database/sql/driver"

// convertUUID does nothing before Go 1.27, which added the uuid package.
func convertUUID(any) (driver.Value, bool) {
	return nil, false
}
