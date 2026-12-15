// #cgo LDFLAGS: -L${SRCDIR}/include
package main

import (
	"database/sql"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"strings"

	"github.com/cloudfoundry-community/go-cfenv"
	"github.com/go-sql-driver/mysql"
	_ "github.com/go-sql-driver/mysql"
	_ "github.com/godror/godror"
	_ "github.com/lib/pq"
)

func main() {
	appEnv, err := cfenv.Current()
	if err != nil {
		panic("not in cloud foundry")
	}

	svcs := appEnv.Services
	dbType := os.Getenv("DB_TYPE")
	if dbType == "" {
		panic("DB_TYPE needs to be set")
	}

	svcName := os.Getenv("SERVICE_NAME")
	if svcName == "" {
		panic("SERVICE_NAME needs to be set")
	}

	svc, err := svcs.WithName(svcName)
	if err != nil {
		panic(err)
	}

	switch {
	case strings.Contains(dbType, "postgres"):
		openAndTest("postgres", svc.Credentials["uri"].(string))
	case strings.Contains(dbType, "mysql"):
		openAndTest("mysql", fmtMysql(svc))
	case strings.Contains(dbType, "oracle"):
		openAndTest("godror", svc.Credentials["uri"].(string))
	default:
		panic(fmt.Sprintf("smoke test: unrecognised DB_TYPE %q", dbType))
	}

	fmt.Printf("tested %s database, things look good, starting web server now.", dbType)

	http.ListenAndServe(fmt.Sprintf(":%s", os.Getenv("PORT")), nil)
}

// set up the mysql connection strings.
func fmtMysql(svc *cfenv.Service) string {
	cfg := mysql.NewConfig()
	var ok bool

	if cfg.User, ok = svc.CredentialString("username"); !ok {
		panic("cannot parse username in mysql config")
	}
	if cfg.Passwd, ok = svc.CredentialString("password"); !ok {
		panic("cannot parse password in mysql config")
	}
	if cfg.DBName, ok = svc.CredentialString("db_name"); !ok {
		panic("cannot parse db_name in mysql config")
	}

	cfg.Net = "tcp"
	cfg.Addr = fmt.Sprintf("%s", svc.Credentials["host"].(string))

	return cfg.FormatDSN()
}

func openAndTest(dbType string, dsn interface{}) {
	db, err := sql.Open(dbType, fmt.Sprintf("%v", dsn))
	if err != nil {
		panic(err)
	}

	switch dbType {
	case "postgres":
		runPostgreSQLSmokeTest(db)
	case "mysql":
		runMySQLSmokeTest(db)
	case "godror":
		runOracleSQLSmokeTest(db)
	default:
		panic(fmt.Sprintf("smoke test: unrecognised DB_TYPE %q", dbType))
	}
}

func runMySQLSmokeTest(db *sql.DB) {
	// create the table.
	if _, err := db.Exec("create table smoke (id integer, name text)"); err != nil {
		panic(err)
	}

	// insert into the table.
	if _, err := db.Exec("insert into smoke values (?, 'smoke')", 1); err != nil {
		panic(err)
	}

	if f := os.Getenv("ENABLE_FUNCTIONS"); f != "" {
		yes, err := strconv.ParseBool(f)
		if err != nil {
			panic(err)
		}

		if yes {
			// test a function.
			if _, err := db.Exec("create function hello(id INT) returns CHAR(50) return 'foobar'"); err != nil {
				panic(err)
			}
		}
	}

	// cleanup
	if _, err := db.Exec("drop table smoke"); err != nil {
		panic(err)
	}
}

func runPostgreSQLSmokeTest(db *sql.DB) {
	// create the table.
	if _, err := db.Exec("create table smoke (id integer, name text)"); err != nil {
		panic(err)
	}

	// insert into the table.
	if _, err := db.Exec("insert into smoke values ($1, 'smoke')", 1); err != nil {
		panic(err)
	}

	// cleanup
	if _, err := db.Exec("drop table smoke"); err != nil {
		panic(err)
	}
}

func runOracleSQLSmokeTest(db *sql.DB) {
	if _, err := db.Exec("CREATE TABLE smoke (id integer, name varchar2(10))"); err != nil {
		panic(err)
	}

	if _, err := db.Exec("INSERT INTO smoke VALUES (1, 'smoke')"); err != nil {
		panic(err)
	}

	if _, err := db.Exec("DROP TABLE smoke"); err != nil {
		panic(err)
	}
}
