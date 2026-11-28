/*
Copyright (c) 2026 Microbus LLC and various contributors

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

	http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package main

import (
	"net/url"
	"strings"

	"github.com/go-sql-driver/mysql"
)

const redacted = "REDACTED"

// redactDSN replaces the password in a DSN with REDACTED, so credentials never land in an artifact. It reads each
// DSN shape sequel's Open takes as that shape's parser does: the MySQL driver's own format (with or without a
// mysql:// or mariadb:// prefix), a URL, and a PostgreSQL keyword DSN (with or without a pgx+dsn:// or
// cockroachdb+dsn:// prefix). A URL, or a prefixed MySQL DSN, that its parser refuses is redacted whole after its
// scheme, since nothing then says where its password is.
func redactDSN(dsn string) string {
	lower := strings.ToLower(dsn)
	for _, scheme := range []string{"mysql://", "mariadb://"} {
		if strings.HasPrefix(lower, scheme) {
			cfg, err := mysql.ParseDSN(dsn[len(scheme):])
			if err != nil {
				return dsn[:len(scheme)] + redacted
			}
			return dsn[:len(scheme)] + redactMySQL(dsn[len(scheme):], cfg)
		}
	}
	for _, scheme := range []string{"pgx+dsn://", "cockroachdb+dsn://"} {
		if strings.HasPrefix(lower, scheme) {
			return dsn[:len(scheme)] + redactKeywords(dsn[len(scheme):])
		}
	}
	if scheme := strings.Index(dsn, "://"); scheme >= 0 {
		return redactURL(dsn, dsn[:scheme+3])
	}
	// No scheme: the MySQL driver's format when the driver reads a password in it (its user may be named file),
	// otherwise a keyword DSN or a SQLite file, which names no password
	if cfg, err := mysql.ParseDSN(dsn); err == nil && cfg.Passwd != "" {
		return redactMySQL(dsn, cfg)
	}
	return redactKeywords(dsn)
}

// redactMySQL redacts the password cfg read from dsn, a DSN in the MySQL driver's format: user:password@net(addr)/db,
// where the password runs from the user's first colon to the last @ ahead of the database name.
func redactMySQL(dsn string, cfg *mysql.Config) string {
	if cfg.Passwd == "" {
		return dsn
	}
	userinfo := cfg.User + ":" + cfg.Passwd + "@"
	if !strings.HasPrefix(dsn, userinfo) {
		return redacted
	}
	return cfg.User + ":" + redacted + dsn[len(userinfo)-1:]
}

// redactURL redacts a URL DSN's password and the value of every query parameter that names one: PostgreSQL's
// password and sslpassword, and SQL Server's password, which it also takes in the query. A URL the parser refuses is
// redacted whole after its scheme.
func redactURL(dsn string, scheme string) string {
	u, err := url.Parse(dsn)
	if err != nil {
		return scheme + redacted
	}
	if _, ok := u.User.Password(); ok {
		u.User = url.UserPassword(u.User.Username(), redacted)
	}
	params := strings.Split(u.RawQuery, "&")
	for i, param := range params {
		key, _, _ := strings.Cut(param, "=")
		if unescaped, err := url.QueryUnescape(key); err != nil || isSecretKey(unescaped) {
			params[i] = key + "=" + redacted
		}
	}
	u.RawQuery = strings.Join(params, "&")
	return u.String()
}

// redactKeywords redacts the value of every key that names a password in a keyword DSN (host=h password='a b'),
// read as pgx reads one: key=value pairs apart by spaces, a value in single quotes when it holds a space, and a
// backslash escaping the character after it. Text holding no = is returned as it is.
func redactKeywords(dsn string) string {
	var b strings.Builder
	rest := dsn
	for {
		eq := strings.IndexByte(rest, '=')
		if eq < 0 {
			b.WriteString(rest)
			return b.String()
		}
		key := strings.TrimSpace(rest[:eq])
		b.WriteString(rest[:eq+1])
		rest = rest[eq+1:]
		value := strings.TrimLeft(rest, keywordSpace)
		b.WriteString(rest[:len(rest)-len(value)])
		n := keywordValueLen(value)
		switch {
		case !isSecretKey(key):
			b.WriteString(value[:n])
		case strings.HasPrefix(value, "'"):
			b.WriteString("'" + redacted + "'")
		default:
			b.WriteString(redacted)
		}
		rest = value[n:]
	}
}

// keywordSpace is the white space that ends an unquoted keyword DSN value.
const keywordSpace = " \t\n\r\v\f"

// keywordValueLen is the length of the keyword DSN value s starts with, its quotes included. A value whose quote
// never closes runs to the end of s.
func keywordValueLen(s string) int {
	quoted := strings.HasPrefix(s, "'")
	i := 0
	if quoted {
		i = 1
	}
	for ; i < len(s); i++ {
		switch {
		case s[i] == '\\':
			i++
		case quoted && s[i] == '\'':
			return i + 1
		case !quoted && strings.IndexByte(keywordSpace, s[i]) >= 0:
			return i
		}
	}
	return len(s)
}

// isSecretKey reports whether a DSN key names a password: password, sslpassword, SQL Server's pwd, in any case.
func isSecretKey(key string) bool {
	key = strings.ToLower(key)
	return strings.Contains(key, "password") || key == "pwd"
}
