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
	"testing"
	"uuid"
)

func TestConvertUUID(t *testing.T) {
	u := uuid.MustParse("97b6a4e0-5323-43e9-82c8-88110d6686d6")
	var nilPtr *uuid.UUID

	for _, tc := range []struct {
		name string
		arg  any
		want driver.Value
	}{
		{"value", u, "97b6a4e0-5323-43e9-82c8-88110d6686d6"},
		{"pointer", &u, "97b6a4e0-5323-43e9-82c8-88110d6686d6"},
		{"nil pointer", nilPtr, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// database/sql/driver converts uuid.UUID arguments since Go 1.27.
			std, err := driver.DefaultParameterConverter.ConvertValue(tc.arg)
			if err != nil || std != tc.want {
				t.Fatalf("DefaultParameterConverter: got %#v, %v; want %#v", std, err, tc.want)
			}

			got, err := converter{}.ConvertValue(tc.arg)
			if err != nil {
				t.Fatal("uuid.UUID not convertible", err)
			}
			if got != tc.want {
				t.Fatalf("uuid.UUID not converted, got %#v %T; want %#v", got, got, tc.want)
			}
		})
	}
}
