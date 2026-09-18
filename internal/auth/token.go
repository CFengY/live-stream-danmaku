package auth

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"strconv"
	"strings"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

const TokenTTL = 2 * time.Hour
const issuer = "livestream-danmaku"
const audience = "danmaku-api"

type Tokens struct{ secret []byte }

// Identity 是通过验签的 token 身份信息，用于用户查询和单个 token 撤销。
type Identity struct {
	UserID    uint64
	JTI       string
	ExpiresAt time.Time
}

// NewTokens 创建 JWT 签发与校验组件，并检查密钥长度。
//
// 参数：secret：HS256 签名密钥，至少 32 字节，由服务端配置提供。
// 返回：*Tokens：配置好密钥的组件；error：密钥过短时返回错误，此时组件为 nil。
func NewTokens(secret string) (*Tokens, error) {
	if len(secret) < 32 {
		return nil, errors.New("JWT_SECRET must contain at least 32 bytes")
	}
	return &Tokens{secret: []byte(secret)}, nil
}

// Issue 为指定用户签发带随机唯一 jti、有效期为 TokenTTL 的 HS256 JWT。
//
// 参数：接收者 t：持有签名密钥的组件；userID：已认证用户的数据库主键，调用方应传入非零 ID。
// 返回：string：签名后的 JWT；error：用户 ID 为零、随机数生成或签名失败时的错误。
func (t *Tokens) Issue(userID uint64) (string, error) {
	if userID == 0 {
		return "", errors.New("invalid user ID")
	}
	var randomID [32]byte
	if _, err := rand.Read(randomID[:]); err != nil {
		return "", err
	}
	now := time.Now()
	claims := jwt.RegisteredClaims{
		ID:     hex.EncodeToString(randomID[:]),
		Issuer: issuer, Subject: strconv.FormatUint(userID, 10),
		Audience:  jwt.ClaimStrings{audience},
		IssuedAt:  jwt.NewNumericDate(now),
		ExpiresAt: jwt.NewNumericDate(now.Add(TokenTTL)),
	}
	return jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString(t.secret)
}

// Verify 校验 JWT 的签名、算法、签发者、受众、时间及非空 jti，读取认证身份。
//
// 参数：接收者 t：持有校验密钥的组件；raw：不带 Bearer 前缀的 JWT 字符串。
// 返回：*Identity：校验后的用户 ID、jti 和过期时间；error：声明或签名无效时的错误，此时身份为 nil。
func (t *Tokens) Verify(raw string) (*Identity, error) {
	claims := &jwt.RegisteredClaims{}
	// 匿名 Keyfunc 回调提供验签密钥；参数 *jwt.Token 是待验签 token，此处不使用。
	// 返回 interface{} 为固定 HS256 密钥，error 为 nil；算法限制由解析选项负责。
	token, err := jwt.ParseWithClaims(raw, claims, func(*jwt.Token) (interface{}, error) {
		return t.secret, nil
	}, jwt.WithValidMethods([]string{"HS256"}), jwt.WithIssuer(issuer),
		jwt.WithAudience(audience), jwt.WithExpirationRequired(), jwt.WithIssuedAt())
	if err != nil || !token.Valid {
		return nil, errors.New("invalid or expired token")
	}
	id, err := strconv.ParseUint(claims.Subject, 10, 64)
	if err != nil || id == 0 {
		return nil, errors.New("invalid token subject")
	}
	if strings.TrimSpace(claims.ID) == "" {
		return nil, errors.New("missing token ID")
	}
	return &Identity{UserID: id, JTI: claims.ID, ExpiresAt: claims.ExpiresAt.Time}, nil
}
