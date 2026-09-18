package infra

import (
	"fmt"

	"github.com/charlesAcmen/livestream-danmaku/internal/config"
	"github.com/charlesAcmen/livestream-danmaku/internal/model"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
)

// InitDB 连接 MySQL、配置连接池并自动迁移弹幕、房间和用户表，保留已有表数据。
//
// 参数：cfg：MySQL 主机、凭据与连接池参数。
// 返回：*gorm.DB：可用的 GORM 数据库对象；error：连接、取连接池或迁移失败时的错误，
// 由调用方决定如何处理。
func InitDB(cfg config.MySQLConfig) (*gorm.DB, error) {
	db, err := gorm.Open(mysql.Open(cfg.DSN()), &gorm.Config{})
	if err != nil {
		return nil, fmt.Errorf("connect to database: %w", err)
	}

	// 未显式配置连接池时 GORM 使用 database/sql 默认值，
	// 高并发下容易在流量峰值处排队，因此这里按配置收敛。
	sqlDB, err := db.DB()
	if err != nil {
		return nil, fmt.Errorf("obtain database pool: %w", err)
	}
	sqlDB.SetMaxOpenConns(cfg.MaxOpenConns)
	sqlDB.SetMaxIdleConns(cfg.MaxIdleConns)
	sqlDB.SetConnMaxLifetime(cfg.ConnMaxLifetime)

	// Auto-Migrate (Create tables if not exist)
	if err := db.AutoMigrate(&model.DanmakuMessage{}, &model.Room{}, &model.User{}); err != nil {
		return nil, fmt.Errorf("auto-migrate tables: %w", err)
	}
	return db, nil
}
