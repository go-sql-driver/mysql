// Go MySQL Driver - A MySQL-Driver for Go's database/sql package
//
// Copyright 2026 The Go-MySQL-Driver Authors. All rights reserved.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at http://mozilla.org/MPL/2.0/.

//go:build go1.27

package mysql

import (
	"database/sql/driver"
	"uuid"
)

// convertUUID converts a uuid.UUID argument to its string form, as the
// database/sql/driver default converter does since Go 1.27.
func convertUUID(v any) (driver.Value, bool) {
	if u, ok := v.(uuid.UUID); ok {
		return u.String(), true
	}
	return nil, false
}
