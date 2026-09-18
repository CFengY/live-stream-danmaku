package service

import (
	"context"
	"errors"
	"regexp"
	"strings"

	"github.com/charlesAcmen/livestream-danmaku/internal/model"
	"golang.org/x/crypto/bcrypt"
	"gorm.io/gorm"
)

var ErrInvalidCredentials = errors.New("invalid username or password")
var ErrInvalidInput = errors.New("username must be 3-50 ASCII letters, digits or underscores; password must be 8-72 bytes")
var usernamePattern = regexp.MustCompile(`^[a-z0-9_]{3,50}$`)

type UserStore interface {
	// Create 保存用户；参数 context.Context 控制取消和超时，*model.User 是待保存用户。
	// 返回 error：成功为 nil，失败为存储错误。
	Create(context.Context, *model.User) error
	// FindByUsername 按用户名查询；参数 context.Context 是查询上下文，string 是用户名。
	// 返回用户和错误；仅错误为 nil 时用户结果有效。
	FindByUsername(context.Context, string) (*model.User, error)
	// FindByID 按主键查询；参数 context.Context 是查询上下文，uint64 是用户 ID。
	// 返回用户和错误；仅错误为 nil 时用户结果有效。
	FindByID(context.Context, uint64) (*model.User, error)
}

type AuthService struct {
	users     UserStore
	dummyHash []byte
}

// NewAuthService 创建认证业务服务，并生成未知用户登录时用于密码比较的占位哈希。
//
// 参数：users：实现 UserStore 接口的用户存储，可使用数据库仓储或测试替身。
// 返回：*AuthService：认证服务；若初始化占位哈希失败，则触发 panic。
func NewAuthService(users UserStore) *AuthService {
	// Use the same bcrypt work for unknown users and existing users.
	hash, err := bcrypt.GenerateFromPassword([]byte("unused-placeholder-password"), bcrypt.DefaultCost)
	if err != nil {
		panic(err)
	}
	return &AuthService{users: users, dummyHash: hash}
}

// normalizeCredentials 去除用户名首尾空格、转为小写，并校验用户名格式和密码字节长度；不修改密码。
//
// 参数：username：用户输入的用户名；password：用户输入的原始密码。
// 返回：string：规范化后的用户名；error：格式或长度不合法时返回 ErrInvalidInput，此时用户名为空字符串。
func normalizeCredentials(username, password string) (string, error) {
	username = strings.ToLower(strings.TrimSpace(username))
	if !usernamePattern.MatchString(username) || len(password) < 8 || len(password) > 72 {
		return "", ErrInvalidInput
	}
	return username, nil
}

// Register 验证注册信息、生成 bcrypt 密码哈希，并保存新用户。
//
// 参数：接收者 s：认证业务服务；ctx：用户存储操作的上下文；username：待注册的用户名；password：原始密码，允许 8–72 字节。
// 返回：*model.User：保存成功的用户，包含主键和密码哈希，哈希不会序列化到 JSON；error：校验、哈希或保存失败时的错误，此时用户为 nil。
func (s *AuthService) Register(ctx context.Context, username, password string) (*model.User, error) {
	username, err := normalizeCredentials(username, password)
	if err != nil {
		return nil, err
	}
	hash, err := bcrypt.GenerateFromPassword([]byte(password), bcrypt.DefaultCost)
	if err != nil {
		return nil, err
	}
	user := &model.User{Username: username, PasswordHash: string(hash)}
	if err := s.users.Create(ctx, user); err != nil {
		return nil, err
	}
	return user, nil
}

// Login 查询用户并校验 bcrypt 密码；未知用户和错误密码使用相同的认证失败结果。
//
// 参数：接收者 s：认证业务服务；ctx：用户查询上下文；username：登录用户名；password：待验证的原始密码。
// 返回：*model.User：认证成功的用户；error：凭据错误或旧用户没有密码哈希时为 ErrInvalidCredentials，数据库异常直接返回，此时用户为 nil。
func (s *AuthService) Login(ctx context.Context, username, password string) (*model.User, error) {
	username, err := normalizeCredentials(username, password)
	if err != nil {
		return nil, ErrInvalidCredentials
	}
	user, err := s.users.FindByUsername(ctx, username)
	if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, err
	}
	hash := s.dummyHash
	if err == nil && user.PasswordHash != "" {
		hash = []byte(user.PasswordHash)
	}
	passwordErr := bcrypt.CompareHashAndPassword(hash, []byte(password))
	if err != nil || user.PasswordHash == "" || passwordErr != nil {
		return nil, ErrInvalidCredentials
	}
	return user, nil
}

// FindUser 按 ID 查询用户，供鉴权流程确认 token 对应的用户仍然存在。
//
// 参数：接收者 s：认证业务服务；ctx：用户查询上下文；id：从已验证 JWT 中取得的用户主键。
// 返回：*model.User 和 error：直接返回用户存储的查询结果，只有 error 为 nil 时用户才有效。
func (s *AuthService) FindUser(ctx context.Context, id uint64) (*model.User, error) {
	return s.users.FindByID(ctx, id)
}
