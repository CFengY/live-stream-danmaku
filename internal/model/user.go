package model

type User struct {
	ID       uint64 `gorm:"primaryKey;autoIncrement" json:"id"`
	Username string `gorm:"type:varchar(50);uniqueIndex;not null" json:"username"`
	// Nullable for existing users migrated from the old schema; these cannot log in.
	PasswordHash string `gorm:"type:varchar(255)" json:"-"`
}
