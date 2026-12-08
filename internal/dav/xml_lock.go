package dav

import (
	"encoding/xml"
)

// Lock XML models (RFC 4918)

type lockInfo struct {
	XMLName   xml.Name   `xml:"DAV: lockinfo"`
	LockScope lockScope  `xml:"DAV: lockscope"`
	LockType  lockType   `xml:"DAV: locktype"`
	Owner     *lockOwner `xml:"DAV: owner"`
}

type lockScope struct {
	Exclusive *struct{} `xml:"DAV: exclusive"`
	Shared    *struct{} `xml:"DAV: shared"`
}

type lockType struct {
	Write *struct{} `xml:"DAV: write"`
}

type lockOwner struct {
	Href string `xml:"DAV: href,omitempty"`
	Text string `xml:",chardata"`
}

type lockDiscoveryProp struct {
	ActiveLocks []activeLock `xml:"d:activelock"`
}

type activeLock struct {
	LockScope activeLockScope `xml:"d:lockscope"`
	LockType  activeLockType  `xml:"d:locktype"`
	Depth     string          `xml:"d:depth"`
	Owner     *lockOwnerResp  `xml:"d:owner,omitempty"`
	Timeout   string          `xml:"d:timeout"`
	LockToken *lockTokenProp  `xml:"d:locktoken"`
	LockRoot  *hrefProp       `xml:"d:lockroot"`
}

type activeLockScope struct {
	Exclusive *struct{} `xml:"d:exclusive,omitempty"`
	Shared    *struct{} `xml:"d:shared,omitempty"`
}

type activeLockType struct {
	Write *struct{} `xml:"d:write,omitempty"`
}

type lockOwnerResp struct {
	Href string `xml:"d:href,omitempty"`
	Text string `xml:",chardata"`
}

type lockTokenProp struct {
	Href string `xml:"d:href"`
}

type supportedLockProp struct {
	LockEntries []lockEntry `xml:"d:lockentry"`
}

type lockEntry struct {
	LockScope activeLockScope `xml:"d:lockscope"`
	LockType  activeLockType  `xml:"d:locktype"`
}
