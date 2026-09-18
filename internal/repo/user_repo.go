package repo

import (
	"context"
	"errors"

	"github.com/charlesAcmen/livestream-danmaku/internal/model"
	"github.com/go-sql-driver/mysql"
	"gorm.io/gorm"
)

var ErrUsernameTaken = errors.New("username already exists")

type UserRepo struct{ db *gorm.DB }

// NewUserRepo 创建用户数据访问对象。
//
// 参数：db：已初始化的 GORM 数据库连接，用于读写 users 表。
// 返回：*UserRepo：持有该连接的用户仓储对象。
func NewUserRepo(db *gorm.DB) *UserRepo { return &UserRepo{db: db} }

// Create 向 users 表插入用户，并将生成的主键回填到 user。
//
// 参数：接收者 r：用户仓储；ctx：控制数据库操作取消和超时的上下文；user：待保存的用户，密码应已转换为哈希。
// 返回：error：成功为 nil；用户名重复为 ErrUsernameTaken；其他情况返回数据库错误。
func (r *UserRepo) Create(ctx context.Context, user *model.User) error {
	err := r.db.WithContext(ctx).Create(user).Error
	var mysqlErr *mysql.MySQLError
	if errors.As(err, &mysqlErr) && mysqlErr.Number == 1062 {
		return ErrUsernameTaken
	}
	return err
}

// FindByUsername 按照用户名查询第一条匹配的用户记录。
//
// 参数：接收者 r：用户仓储；ctx：数据库操作上下文；username：要查询的用户名，认证业务传入规范化后的值。
// 返回：*model.User：接收查询结果的用户对象，仅 error 为 nil 时可使用；error：未找到时为 gorm.ErrRecordNotFound，其他失败返回数据库错误。
func (r *UserRepo) FindByUsername(ctx context.Context, username string) (*model.User, error) {
	var user model.User
	err := r.db.WithContext(ctx).Where("username = ?", username).First(&user).Error
	return &user, err
}

// FindByID 按照用户主键查询用户记录。
//
// 参数：接收者 r：用户仓储；ctx：数据库操作上下文；id：要查询的用户数据库主键。
// 返回：*model.User：接收查询结果的用户对象，仅 error 为 nil 时可使用；error：未找到时为 gorm.ErrRecordNotFound，其他失败返回数据库错误。
func (r *UserRepo) FindByID(ctx context.Context, id uint64) (*model.User, error) {
	var user model.User
	err := r.db.WithContext(ctx).First(&user, id).Error
	return &user, err
}
