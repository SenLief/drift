//go:build !android

package driftcore

func initAndroidNetmonHook() {}

func applyPlatformNetworkSnapshot(_ NetworkSnapshot) {}
