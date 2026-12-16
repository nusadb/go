package nusadbgorm_test

import (
	"bytes"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	nusadbgorm "github.com/nusadb/go/gorm"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
	"gorm.io/gorm/logger"
)

// openGorm starts a server of its own for a test and migrates the given models.
func openGorm(t *testing.T, models ...interface{}) *gorm.DB {
	t.Helper()
	return openGormAs(t, "nusa-root", models...)
}

func openGormAs(t *testing.T, user string, models ...interface{}) *gorm.DB {
	t.Helper()
	port, stop := startServer(t)
	t.Cleanup(stop)
	db, err := gorm.Open(nusadbgorm.Open(fmt.Sprintf("nusadb://%s@127.0.0.1:%d/nusadb", user, port)),
		&gorm.Config{TranslateError: true, Logger: logger.Default.LogMode(logger.Silent)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if conn, err := db.DB(); err == nil {
			_ = conn.Close()
		}
	})
	check(t, db.AutoMigrate(models...))
	return db
}

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// columns gives each column of a table as "name type null/not null default".
func columns(t *testing.T, db *gorm.DB, table string) (out []string) {
	t.Helper()
	types, err := db.Migrator().ColumnTypes(table)
	check(t, err)
	for _, c := range types {
		full, _ := c.ColumnType()
		s := c.Name() + " " + full
		if nullable, _ := c.Nullable(); !nullable {
			s += " not null"
		}
		if def, ok := c.DefaultValue(); ok {
			s += " default " + def
		}
		out = append(out, s)
	}
	return
}

func equal(t *testing.T, what string, got, want interface{}) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Errorf("%s:\n got %v\nwant %v", what, got, want)
	}
}

type Account struct {
	gorm.Model
	Email  string `gorm:"uniqueIndex;size:80;not null"`
	Plan   string `gorm:"default:free"`
	Seats  int    `gorm:"default:3"`
	Active bool   `gorm:"default:true"`
	Score  int32  `gorm:"check:score >= 0"`
	Avatar []byte
	Seen   time.Time
	Amount float64 `gorm:"type:numeric(10,2)"`
	Code   string  `gorm:"unique;comment:the customer's code"`
	Notes  []Note
}

type Note struct {
	ID        uint
	AccountID uint `gorm:"index:idx_note_account,priority:1"`
	Body      string
}

func TestGormModel(t *testing.T) {
	db := openGorm(t, &Account{}, &Note{})
	equal(t, "columns", columns(t, db, "accounts"), []string{
		"id bigint not null", "created_at timestamp with time zone", "updated_at timestamp with time zone",
		"deleted_at timestamp with time zone", "email character varying(80) not null", "plan text default free",
		"seats bigint default 3", "active boolean default true", "score integer", "avatar bytea",
		"seen timestamp with time zone", "amount numeric(10,2)", "code text",
	})

	seen := time.Date(2026, 1, 2, 10, 0, 0, 0, time.FixedZone("WIB", 7*3600))
	in := Account{Email: "a@x", Avatar: []byte{0, 255, 'a'}, Seen: seen, Amount: 12.34, Code: "007", Notes: []Note{{Body: "one"}, {Body: "two"}}}
	check(t, db.Create(&in).Error)
	if in.ID == 0 || in.Plan != "free" || in.Seats != 3 || !in.Active || in.Notes[1].ID == 0 {
		t.Errorf("not read back on create: %+v", in)
	}
	var out Account
	check(t, db.Preload("Notes").First(&out, "code = ?", "007").Error)
	if out.ID != in.ID || !bytes.Equal(out.Avatar, in.Avatar) || !out.Seen.Equal(seen) || out.Amount != 12.34 || len(out.Notes) != 2 {
		t.Errorf("read back %+v", out)
	}

	// A batch where only some rows leave a field at its default.
	batch := []Account{{Email: "b@x", Code: "b", Plan: "pro", Seats: 9}, {Email: "c@x", Code: "c"}}
	check(t, db.Create(&batch).Error)
	if batch[0].Plan != "pro" || batch[1].Plan != "free" || batch[1].Seats != 3 || batch[1].ID != batch[0].ID+1 {
		t.Errorf("batch: %+v", batch)
	}

	if err := db.Create(&Account{Email: "a@x", Code: "d"}).Error; !errors.Is(err, gorm.ErrDuplicatedKey) {
		t.Errorf("duplicate: %v", err)
	}
	if err := db.Create(&Account{Email: "e@x", Code: "e", Score: -1}).Error; !errors.Is(err, gorm.ErrCheckConstraintViolated) {
		t.Errorf("check constraint: %v", err)
	}
	if err := db.Create(&Note{AccountID: 999}).Error; !errors.Is(err, gorm.ErrForeignKeyViolated) {
		t.Errorf("foreign key: %v", err)
	}

	// Soft delete.
	check(t, db.Delete(&out).Error)
	if err := db.First(&Account{}, out.ID).Error; !errors.Is(err, gorm.ErrRecordNotFound) {
		t.Errorf("after a soft delete: %v", err)
	}
	check(t, db.Unscoped().First(&Account{}, out.ID).Error)
}

type Stock struct {
	ID   uint `gorm:"primaryKey;autoIncrement:false"`
	Name string
	N    int
	At   *time.Time
}

func TestGormOnConflict(t *testing.T) {
	db := openGorm(t, &Stock{})
	check(t, db.Create(&[]Stock{{ID: 1, Name: "old", N: 1}, {ID: 2, Name: "two", N: 2}}).Error)
	get := func(id uint) (s Stock) { check(t, db.First(&s, id).Error); return }

	check(t, db.Clauses(clause.OnConflict{DoNothing: true}).Create(&Stock{ID: 1, Name: "no"}).Error)
	equal(t, "DoNothing", get(1).Name, "old")
	check(t, db.Clauses(clause.OnConflict{UpdateAll: true}).Create(&[]Stock{{ID: 1, Name: "new", N: 5}, {ID: 3, Name: "three"}}).Error)
	equal(t, "UpdateAll", get(1), Stock{ID: 1, Name: "new", N: 5})
	check(t, db.Save(&[]Stock{{ID: 2, Name: "saved", N: 7}}).Error)
	equal(t, "Save", get(2), Stock{ID: 2, Name: "saved", N: 7})

	// Values in the clause itself, which the server does not bind.
	at := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	for _, name := range []string{"plain", "it's", `'); DROP TABLE stocks; --`, `back\slash\'`, "$1 ? @x", "", "héé"} {
		res := db.Clauses(clause.OnConflict{
			Columns:   []clause.Column{{Name: "id"}},
			Where:     clause.Where{Exprs: []clause.Expression{gorm.Expr("stocks.n IN ? AND stocks.name <> ?", []int{5, 2, -3}, "x'y")}},
			DoUpdates: clause.Assignments(map[string]interface{}{"name": name, "n": gorm.Expr("stocks.n -?", -2), "at": at}),
		}).Create(&Stock{ID: 1})
		check(t, res.Error)
		got := get(1)
		if got.Name != name || got.N != 7 || got.At == nil || !got.At.Equal(at) {
			t.Errorf("%q: stored %+v", name, got)
		}
		check(t, db.Model(&Stock{}).Where("id = ?", 1).Updates(map[string]interface{}{"n": 5, "at": nil}).Error)
	}
	// The condition that does not hold leaves the row.
	check(t, db.Clauses(clause.OnConflict{
		Columns:   []clause.Column{{Name: "id"}},
		Where:     clause.Where{Exprs: []clause.Expression{gorm.Expr("stocks.n > ?", 100)}},
		DoUpdates: clause.Assignments(map[string]interface{}{"name": "no"}),
	}).Create(&Stock{ID: 1}).Error)
	equal(t, "Where", get(1).Name, "héé")
}

func TestGormReturningAndLocking(t *testing.T) {
	db := openGorm(t, &Stock{})
	check(t, db.Create(&[]Stock{{ID: 1, Name: "a"}, {ID: 2, Name: "b"}}).Error)

	var updated []Stock
	check(t, db.Model(&updated).Clauses(clause.Returning{}).Where("id > ?", 0).Update("n", gorm.Expr("n + ?", 4)).Error)
	if len(updated) != 2 || updated[0].N != 4 {
		t.Errorf("update returned %+v", updated)
	}
	var deleted []Stock
	check(t, db.Clauses(clause.Returning{Columns: []clause.Column{{Name: "name"}}}).Where("id = ?", 2).Delete(&deleted).Error)
	if len(deleted) != 1 || deleted[0].Name != "b" {
		t.Errorf("delete returned %+v", deleted)
	}

	// A row locked in one transaction is refused to another: the server does not wait.
	check(t, db.Transaction(func(tx *gorm.DB) error {
		check(t, tx.Clauses(clause.Locking{Strength: "UPDATE"}).First(&Stock{}, 1).Error)
		other := db.Begin()
		defer other.Rollback()
		if err := other.Clauses(clause.Locking{Strength: "UPDATE", Options: "NOWAIT"}).First(&Stock{}, 1).Error; err == nil {
			t.Error("the row was not locked")
		}
		return nil
	}))
}

func TestGormNestedTransaction(t *testing.T) {
	db := openGorm(t, &Stock{})
	check(t, db.Transaction(func(tx *gorm.DB) error {
		check(t, tx.Create(&Stock{ID: 1}).Error)
		undo := errors.New("undo")
		if err := tx.Transaction(func(inner *gorm.DB) error {
			check(t, inner.Create(&Stock{ID: 2}).Error)
			return undo
		}); !errors.Is(err, undo) {
			t.Errorf("inner: %v", err)
		}
		return tx.Transaction(func(inner *gorm.DB) error { return inner.Create(&Stock{ID: 3}).Error })
	}))
	var ids []uint
	check(t, db.Model(&Stock{}).Order("id").Pluck("id", &ids).Error)
	equal(t, "ids", ids, []uint{1, 3})
}

func TestGormQuotesIdentifiers(t *testing.T) {
	for in, want := range map[string]string{
		`name`:                     `"name"`,
		`users.name`:               `"users"."name"`,
		`"users"."name"`:           `"users"."name"`,
		`"a.b".c`:                  `"a.b"."c"`,
		`a"b`:                      `"a""b"`,
		`"a""b"`:                   `"a""b"`,
		`id" DESC; DROP TABLE x--`: `"id"" DESC; DROP TABLE x--"`,
		`"id" DESC; --"`:           `"""id"" DESC; --"""`,
		`"`:                        `""""`,
		`a".b`:                     `"a"""."b"`,
	} {
		var b strings.Builder
		nusadbgorm.Dialector{}.QuoteTo(&b, in)
		if b.String() != want {
			t.Errorf("%s: got %s, want %s", in, b.String(), want)
		}
	}
}

type ProductV1 struct {
	ID    uint `gorm:"primaryKey;autoIncrement:false"`
	Name  string
	Code  string `gorm:"size:20;default:'x'"`
	Count int16
	Size  string
}

type ProductV2 struct {
	ID    uint   `gorm:"primaryKey;autoIncrement:false"`
	Name  string `gorm:"type:varchar(60);not null;default:none"`
	Code  string `gorm:"size:40;default:null"`
	Count int64  `gorm:"index:idx_products_count,sort:desc,where:count > 0;comment:how many"`
	Size  int
	Extra *string `gorm:"unique"`
}

func (ProductV1) TableName() string { return "products" }
func (ProductV2) TableName() string { return "products" }

// alters holds the statements a migration ran that change something.
type alters struct{ statements []string }

func recorded(db *gorm.DB) (*gorm.DB, *alters) {
	a := &alters{}
	session := db.Session(&gorm.Session{})
	_ = session.Callback().Raw().After("gorm:raw").Register("test:record", func(tx *gorm.DB) {
		if sql := tx.Statement.SQL.String(); !strings.HasPrefix(sql, "SELECT") {
			a.statements = append(a.statements, sql)
		}
	})
	return session, a
}

func TestGormAutoMigrateChanges(t *testing.T) {
	db := openGorm(t, &ProductV1{})
	check(t, db.Create(&ProductV1{ID: 1, Name: "a", Size: "12"}).Error)
	session, ran := recorded(db)
	check(t, session.AutoMigrate(&ProductV2{}))
	equal(t, "columns", columns(t, db, "products"), []string{
		"id bigint not null", "name character varying(60) default none", "code character varying(40)",
		"count bigint", "size bigint", "extra text",
	})
	if m := db.Migrator(); !m.HasIndex(&ProductV2{}, "idx_products_count") || !m.HasConstraint(&ProductV2{}, "uni_products_extra") {
		t.Error("the index or the constraint is missing")
	}
	var got ProductV2
	check(t, db.First(&got, 1).Error)
	if got.Name != "a" || got.Size != 12 {
		t.Errorf("data after the migration: %+v", got)
	}
	// Nothing is left to do the second time.
	ran.statements = nil
	check(t, session.AutoMigrate(&ProductV2{}))
	equal(t, "second run", ran.statements, []string(nil))
}

type LegacyOwner struct {
	ID   uint `gorm:"primaryKey;autoIncrement:false"`
	Name string
}

type LegacyItem struct {
	ID            uint   `gorm:"primaryKey;autoIncrement:false"`
	Label         string `gorm:"size:5"`
	Data          []byte
	At            time.Time
	Count         int
	Big           int64
	LegacyOwnerID uint
	LegacyOwner   LegacyOwner
}

// TestGormUpgradesOldTables migrates tables as version 0.1.0 of this dialector created them. Data
// that would not fit, or would change, in the types used today stays as it is.
func TestGormUpgradesOldTables(t *testing.T) {
	db := openGorm(t)
	for _, s := range []string{
		`CREATE TABLE "legacy_owners" ("id" INT,"name" TEXT,PRIMARY KEY ("id"))`,
		`CREATE TABLE "legacy_items" ("id" INT,"label" TEXT,"data" TEXT,"at" TIMESTAMP,"count" INT,"big" INT DEFAULT 4,"legacy_owner_id" INT,PRIMARY KEY ("id"),CONSTRAINT "fk_legacy_items_legacy_owner" FOREIGN KEY ("legacy_owner_id") REFERENCES "legacy_owners"("id"))`,
		`INSERT INTO legacy_owners VALUES (1, 'o')`,
		`INSERT INTO legacy_items VALUES (1, 'longer than five', 'raw', '2026-01-02 10:00:00', 7, 8, 1)`,
	} {
		check(t, db.Exec(s).Error)
	}
	check(t, db.AutoMigrate(&LegacyOwner{}, &LegacyItem{}))
	equal(t, "columns", columns(t, db, "legacy_items"), []string{
		"id integer not null", "label text", "data text", "at timestamp without time zone",
		"count bigint", "big bigint default 4", "legacy_owner_id bigint",
	})
	var item LegacyItem
	check(t, db.Preload("LegacyOwner").First(&item, 1).Error)
	if item.Label != "longer than five" || string(item.Data) != "raw" || item.At.Hour() != 10 || item.Count != 7 || item.Big != 8 || item.LegacyOwner.Name != "o" {
		t.Errorf("data after the upgrade: %+v", item)
	}
	// And they take new rows, with what did not fit an INT.
	at := time.Date(2026, 5, 6, 7, 8, 9, 0, time.FixedZone("WIB", 7*3600))
	check(t, db.Create(&LegacyItem{ID: 2, Label: "b", Data: []byte("x"), At: at, Big: 1 << 40, LegacyOwnerID: 1}).Error)
	var added LegacyItem
	check(t, db.First(&added, 2).Error)
	if string(added.Data) != "x" || added.At.Hour() != 7 || added.Big != 1<<40 {
		t.Errorf("a new row: %+v", added)
	}
}

func TestGormMigratorInAnotherSchema(t *testing.T) {
	db := openGormAs(t, "nusadb-root") // creating a schema takes a superuser
	check(t, db.Exec(`CREATE SCHEMA app`).Error)
	type Thing struct {
		ID   uint
		Name string `gorm:"index:idx_app_things_name"`
	}
	scoped := db.Table("app.things")
	check(t, scoped.AutoMigrate(&Thing{}))
	check(t, db.Table("app.things").AutoMigrate(&Thing{}))
	m := db.Migrator()
	if !m.HasTable("app.things") || m.HasTable("things") || !m.HasColumn("app.things", "name") {
		t.Error("the table is not found under its schema, or is found elsewhere")
	}
	if types, err := m.ColumnTypes("app.things"); err != nil || len(types) != 2 {
		t.Errorf("ColumnTypes: %v, %v", types, err)
	}
	check(t, db.Table("app.things").Create(&Thing{Name: "a"}).Error)
}

func TestGormMigratorIntrospection(t *testing.T) {
	db := openGorm(t, &Account{}, &Note{})
	m := db.Migrator()
	equal(t, "database", m.CurrentDatabase(), "nusadb")
	tables, err := m.GetTables()
	check(t, err)
	equal(t, "tables", tables, []string{"accounts", "notes"})

	types, err := m.ColumnTypes(&Account{})
	check(t, err)
	for _, c := range types {
		pk, _ := c.PrimaryKey()
		auto, _ := c.AutoIncrement()
		unique, _ := c.Unique()
		comment, _ := c.Comment()
		got := []interface{}{pk, auto, unique, comment}
		switch c.Name() {
		case "id":
			equal(t, "id", got, []interface{}{true, true, false, ""})
		case "code":
			equal(t, "code", got, []interface{}{false, false, true, "the customer's code"})
		case "email":
			equal(t, "email", got, []interface{}{false, false, false, ""})
			if n, _ := c.Length(); n != 80 || c.DatabaseTypeName() != "varchar" {
				t.Errorf("email: %s(%d)", c.DatabaseTypeName(), n)
			}
		}
	}
	indexes, err := m.GetIndexes(&Note{})
	check(t, err)
	var got []string
	for _, i := range indexes {
		unique, _ := i.Unique()
		primary, _ := i.PrimaryKey()
		got = append(got, fmt.Sprintf("%s%v unique=%t primary=%t", i.Name(), i.Columns(), unique, primary))
	}
	for _, want := range []string{"idx_note_account[account_id] unique=false primary=false", "notes_pkey[id] unique=true primary=true"} {
		if !strings.Contains(strings.Join(got, ";"), want) {
			t.Errorf("indexes %v lack %s", got, want)
		}
	}
	check(t, m.DropIndex(&Note{}, "idx_note_account"))
	if m.HasIndex(&Note{}, "idx_note_account") {
		t.Error("the index is still there")
	}
	// A referenced table goes too, with the foreign keys on it.
	check(t, m.DropTable(&Account{}))
	if m.HasTable(&Account{}) {
		t.Error("the table is still there")
	}
}

func TestGormPreparedStatements(t *testing.T) {
	db := openGorm(t, &Stock{}).Session(&gorm.Session{PrepareStmt: true})
	for i := 1; i <= 3; i++ {
		at := time.Now().Truncate(time.Microsecond)
		check(t, db.Create(&Stock{ID: uint(i), Name: "007", At: &at}).Error)
		var s Stock
		check(t, db.Where("name = ? AND id = ?", "007", i).First(&s).Error)
		if !s.At.Equal(at) {
			t.Errorf("At %v, want %v", s.At, at)
		}
	}
}
