package elasticache

import (
	"time"
)

// EngineMajorVersionNotification is the record preventing
// duplicate notification emails for the same update+replication group.
type EngineMajorVersionNotification struct {
	ServiceUpdateName  string `gorm:"primaryKey; not null"`
	ReplicationGroupID string `gorm:"primaryKey; not null"`
	NotifiedAt         time.Time
}
