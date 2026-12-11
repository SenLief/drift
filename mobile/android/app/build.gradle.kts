import org.gradle.api.GradleException
import java.util.Properties

plugins {
    id("com.android.application")
    id("org.jetbrains.kotlin.android")
    id("org.jetbrains.kotlin.plugin.compose")
    id("org.jetbrains.kotlin.plugin.serialization")
}

val keystoreProps = Properties().apply {
    val propsFile = rootProject.file("keystore.properties")
    if (propsFile.isFile) {
        propsFile.inputStream().use { load(it) }
    }
}

fun signingSetting(envKey: String, propKey: String): String =
    System.getenv(envKey)?.trim()?.takeIf { it.isNotEmpty() }
        ?: keystoreProps.getProperty(propKey)?.trim()?.takeIf { it.isNotEmpty() }
        ?: ""

val releaseStorePathRaw = signingSetting("DRIFT_ANDROID_KEYSTORE_PATH", "storeFile")
val releaseStoreFile = releaseStorePathRaw.takeIf { it.isNotEmpty() }?.let { raw ->
    val expanded = if (raw.startsWith("~/")) {
        System.getProperty("user.home") + raw.removePrefix("~")
    } else {
        raw
    }
    val f = file(expanded)
    if (f.isAbsolute) f else rootProject.file(expanded)
}
val releaseStorePassword = signingSetting("DRIFT_ANDROID_STORE_PASSWORD", "storePassword")
val releaseKeyAlias = signingSetting("DRIFT_ANDROID_KEY_ALIAS", "keyAlias")
val releaseKeyPassword = signingSetting("DRIFT_ANDROID_KEY_PASSWORD", "keyPassword")
val requireReleaseSigning = System.getenv("DRIFT_REQUIRE_RELEASE_SIGNING") == "1" ||
    (findProperty("requireReleaseSigning")?.toString()?.equals("true", ignoreCase = true) == true)
val hasReleaseSigning = releaseStoreFile != null &&
    releaseStoreFile.isFile &&
    releaseStorePassword.isNotEmpty() &&
    releaseKeyAlias.isNotEmpty() &&
    releaseKeyPassword.isNotEmpty()

val driftVersionRaw = (findProperty("driftVersion") as String?)
    ?.trim()
    ?.takeIf { it.isNotEmpty() }
    ?: System.getenv("DRIFT_VERSION")?.trim()?.takeIf { it.isNotEmpty() }
    ?: "0.0.3"
val driftVersionPlain = driftVersionRaw.removePrefix("v")
val driftVersionCode = run {
    val nums = Regex("""^(\d+)\.(\d+)\.(\d+)""").find(driftVersionPlain)?.groupValues
    if (nums != null) {
        val major = nums[1].toIntOrNull() ?: 0
        val minor = nums[2].toIntOrNull() ?: 0
        val patch = nums[3].toIntOrNull() ?: 0
        (major * 10000 + minor * 100 + patch).coerceAtLeast(1)
    } else {
        1
    }
}

android {
    namespace = "com.drift.drop"
    compileSdk = 35

    defaultConfig {
        applicationId = "com.drift.drop"
        minSdk = 26
        targetSdk = 35
        versionCode = driftVersionCode
        versionName = driftVersionPlain

        ndk {
            abiFilters += listOf("arm64-v8a")
        }
    }

    signingConfigs {
        if (hasReleaseSigning) {
            create("release") {
                storeFile = releaseStoreFile
                storePassword = releaseStorePassword
                keyAlias = releaseKeyAlias
                keyPassword = releaseKeyPassword
                enableV1Signing = true
                enableV2Signing = true
                enableV3Signing = true
            }
        }
    }

    buildTypes {
        release {
            isMinifyEnabled = true
            isShrinkResources = true
            signingConfig = when {
                hasReleaseSigning -> signingConfigs.getByName("release")
                requireReleaseSigning -> throw GradleException(
                    "Release signing is required (DRIFT_REQUIRE_RELEASE_SIGNING=1), but Android keystore configuration is missing or storeFile does not exist ($releaseStorePathRaw). " +
                        "Configure DRIFT_ANDROID_KEYSTORE_PATH / DRIFT_ANDROID_STORE_PASSWORD / DRIFT_ANDROID_KEY_ALIAS / DRIFT_ANDROID_KEY_PASSWORD or mobile/android/keystore.properties.",
                )
                else -> {
                    logger.warn("WARNING: Release keystore not configured; falling back to debug signing. Run ./scripts/init-signing-keys.sh for fixed upgradeable signing.")
                    signingConfigs.getByName("debug")
                }
            }
            proguardFiles(
                getDefaultProguardFile("proguard-android-optimize.txt"),
                "proguard-rules.pro"
            )
        }
    }

    compileOptions {
        sourceCompatibility = JavaVersion.VERSION_17
        targetCompatibility = JavaVersion.VERSION_17
    }

    kotlinOptions {
        jvmTarget = "17"
    }

    buildFeatures {
        compose = true
        buildConfig = true
    }

    packaging {
        resources {
            excludes += "/META-INF/{AL2.0,LGPL2.1}"
        }
    }
}

dependencies {
    implementation(files("libs/driftcore.aar"))

    val composeBom = platform("androidx.compose:compose-bom:2025.05.01")
    implementation(composeBom)
    implementation("androidx.compose.ui:ui")
    implementation("androidx.compose.ui:ui-graphics")
    implementation("androidx.compose.ui:ui-tooling-preview")
    implementation("androidx.compose.material3:material3")
    implementation("androidx.compose.material:material-icons-extended")

    implementation("androidx.core:core-ktx:1.15.0")
    implementation("androidx.activity:activity-compose:1.9.3")
    implementation("androidx.lifecycle:lifecycle-runtime-ktx:2.8.7")
    implementation("androidx.lifecycle:lifecycle-runtime-compose:2.8.7")
    implementation("androidx.documentfile:documentfile:1.0.1")

    implementation("org.jetbrains.kotlinx:kotlinx-coroutines-android:1.10.2")
    implementation("org.jetbrains.kotlinx:kotlinx-serialization-json:1.8.1")

    // Pure-Java QR encode/decode (no GMS dependency) + CameraX viewfinder
    implementation("com.google.zxing:core:3.5.3")
    val cameraxVersion = "1.4.2"
    implementation("androidx.camera:camera-core:$cameraxVersion")
    implementation("androidx.camera:camera-camera2:$cameraxVersion")
    implementation("androidx.camera:camera-lifecycle:$cameraxVersion")
    implementation("androidx.camera:camera-view:$cameraxVersion")

    debugImplementation("androidx.compose.ui:ui-tooling")
}
