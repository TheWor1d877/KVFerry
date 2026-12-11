package remote

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/TheWor1d877/KVFerry/storage/internal/telemetry"
)

// MembershipFileName 是环成员快照文件名（D282），落在节点数据目录下。
const MembershipFileName = "remote-ring.json"

// Membership 是环成员快照（D282）：members 为排序后的远端节点列表，
// replication_factor 为远端副本数。
type Membership struct {
	Members           []string `json:"members"`
	ReplicationFactor int      `json:"replication_factor"`
}

// MembershipPath 返回数据目录下的成员快照路径（D282）。
func MembershipPath(dataDir string) string {
	return filepath.Join(dataDir, MembershipFileName)
}

// NormalizeMembership 返回成员排序后的副本，调用方修改不影响入参（D282）。
func NormalizeMembership(m Membership) Membership {
	out := Membership{
		Members:           append([]string(nil), m.Members...),
		ReplicationFactor: m.ReplicationFactor,
	}
	sort.Strings(out.Members)
	return out
}

// LoadMembership 读取成员快照（D282）：文件缺失或内容损坏按无快照返回
// ok=false，损坏另外打一条 warn 日志；读到的成员按字典序归一。
func LoadMembership(path string, log *telemetry.Logger) (Membership, bool) {
	if log == nil {
		log = telemetry.New()
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			log.Warn("remote membership snapshot unreadable", telemetry.Fields{
				Result: "missing",
				Reason: err.Error(),
			})
		}
		return Membership{}, false
	}
	var m Membership
	if err := json.Unmarshal(raw, &m); err != nil {
		log.Warn("remote membership snapshot unreadable", telemetry.Fields{
			Result: "corrupt",
			Reason: err.Error(),
		})
		return Membership{}, false
	}
	return NormalizeMembership(m), true
}

// SaveMembership 写入成员快照（D282）：成员排序后编码，先写同目录临时文件再
// 原子改名，避免半写文件被下次启动读到。
func SaveMembership(path string, m Membership, log *telemetry.Logger) error {
	normalized := NormalizeMembership(m)
	data, err := json.Marshal(normalized)
	if err != nil {
		return fmt.Errorf("encode membership snapshot: %w", err)
	}
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("create membership snapshot dir: %w", err)
	}
	tmp, err := os.CreateTemp(dir, MembershipFileName+".tmp")
	if err != nil {
		return fmt.Errorf("create membership snapshot temp: %w", err)
	}
	tmpName := tmp.Name()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
		return fmt.Errorf("write membership snapshot: %w", err)
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return fmt.Errorf("close membership snapshot: %w", err)
	}
	if err := os.Rename(tmpName, path); err != nil {
		_ = os.Remove(tmpName)
		return fmt.Errorf("rename membership snapshot: %w", err)
	}
	if log != nil {
		log.Info("remote membership snapshot saved", telemetry.Fields{
			Result:            "saved",
			Members:           strings.Join(normalized.Members, ","),
			ReplicationFactor: normalized.ReplicationFactor,
		})
	}
	return nil
}

// Changed 比对上一个快照与当前成员和副本数（D282）：没有上一个快照时视为
// 无变化，由装配方写入当前快照。
func Changed(prev Membership, prevOK bool, current Membership) bool {
	if !prevOK {
		return false
	}
	a := NormalizeMembership(prev)
	b := NormalizeMembership(current)
	if a.ReplicationFactor != b.ReplicationFactor {
		return true
	}
	if len(a.Members) != len(b.Members) {
		return true
	}
	for i := range a.Members {
		if a.Members[i] != b.Members[i] {
			return true
		}
	}
	return false
}
