package auth

import (
	"strings"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

// TestTokens 测试 JWT 正常签发与校验，以及过期、错误签名、算法、声明和畸形 token 的拒绝行为。
//
// 参数：t：Go 测试框架的测试上下文，负责组织子测试和报告错误。
// 返回：无返回值；通过 t 的断言报告测试是否通过。
func TestTokens(t *testing.T) {
	secret := strings.Repeat("s", 32)
	tokens, err := NewTokens(secret)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := tokens.Issue(42)
	if err != nil {
		t.Fatal(err)
	}
	identity, err := tokens.Verify(raw)
	if err != nil || identity.UserID != 42 || identity.JTI == "" || !identity.ExpiresAt.After(time.Now()) {
		t.Fatalf("identity=%+v err=%v", identity, err)
	}
	second, err := tokens.Issue(42)
	if err != nil {
		t.Fatal(err)
	}
	other, err := tokens.Verify(second)
	if err != nil || other.JTI == identity.JTI {
		t.Fatal("same user logins must have distinct jti")
	}
	if _, err := tokens.Issue(0); err == nil {
		t.Fatal("issued token for zero user")
	}
	if _, err := NewTokens("short"); err == nil {
		t.Fatal("accepted weak secret")
	}
	for _, tc := range []struct {
		name   string
		method jwt.SigningMethod
		key    string
		claims jwt.RegisteredClaims
	}{
		{"missing jti", jwt.SigningMethodHS256, secret, jwt.RegisteredClaims{Issuer: issuer, Audience: jwt.ClaimStrings{audience}, Subject: "42", ExpiresAt: jwt.NewNumericDate(time.Now().Add(time.Hour))}},
		{"blank jti", jwt.SigningMethodHS256, secret, jwt.RegisteredClaims{ID: "  ", Issuer: issuer, Audience: jwt.ClaimStrings{audience}, Subject: "42", ExpiresAt: jwt.NewNumericDate(time.Now().Add(time.Hour))}},
		{"expired", jwt.SigningMethodHS256, secret, jwt.RegisteredClaims{ID: "test-jti", Issuer: issuer, Audience: jwt.ClaimStrings{audience}, Subject: "42", ExpiresAt: jwt.NewNumericDate(time.Now().Add(-time.Hour))}},
		{"missing expiry", jwt.SigningMethodHS256, secret, jwt.RegisteredClaims{ID: "test-jti", Issuer: issuer, Audience: jwt.ClaimStrings{audience}, Subject: "42"}},
		{"wrong key", jwt.SigningMethodHS256, strings.Repeat("x", 32), jwt.RegisteredClaims{ID: "test-jti", Issuer: issuer, Audience: jwt.ClaimStrings{audience}, Subject: "42", ExpiresAt: jwt.NewNumericDate(time.Now().Add(time.Hour))}},
		{"wrong algorithm", jwt.SigningMethodHS384, secret, jwt.RegisteredClaims{ID: "test-jti", Issuer: issuer, Audience: jwt.ClaimStrings{audience}, Subject: "42", ExpiresAt: jwt.NewNumericDate(time.Now().Add(time.Hour))}},
		{"wrong issuer", jwt.SigningMethodHS256, secret, jwt.RegisteredClaims{ID: "test-jti", Issuer: "other", Audience: jwt.ClaimStrings{audience}, Subject: "42", ExpiresAt: jwt.NewNumericDate(time.Now().Add(time.Hour))}},
		{"wrong audience", jwt.SigningMethodHS256, secret, jwt.RegisteredClaims{ID: "test-jti", Issuer: issuer, Audience: jwt.ClaimStrings{"other"}, Subject: "42", ExpiresAt: jwt.NewNumericDate(time.Now().Add(time.Hour))}},
		{"invalid subject", jwt.SigningMethodHS256, secret, jwt.RegisteredClaims{ID: "test-jti", Issuer: issuer, Audience: jwt.ClaimStrings{audience}, Subject: "0", ExpiresAt: jwt.NewNumericDate(time.Now().Add(time.Hour))}},
	} {
		// 匿名子测试验证当前无效 token 被拒绝；参数 t 是子测试上下文，无返回值。
		t.Run(tc.name, func(t *testing.T) {
			raw, err := jwt.NewWithClaims(tc.method, tc.claims).SignedString([]byte(tc.key))
			if err != nil {
				t.Fatal(err)
			}
			if _, err := tokens.Verify(raw); err == nil {
				t.Fatal("accepted invalid token")
			}
		})
	}
	for _, raw := range []string{"", "malformed", raw + "tampered"} {
		if _, err := tokens.Verify(raw); err == nil {
			t.Fatal("accepted malformed token")
		}
	}
}
