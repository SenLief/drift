# Keep gomobile JNI bindings
-keep class com.drift.core.** { *; }
-keep class go.** { *; }

# Keep kotlinx.serialization DTOs & generated serializers
-keepattributes *Annotation*, InnerClasses, Signature
-keep class com.drift.drop.data.** { *; }
-keepclassmembers class kotlinx.serialization.json.** {
    *** Companion;
}
-keepclasseswithmembers class kotlinx.serialization.json.** {
    kotlinx.serialization.KSerializer serializer(...);
}
-keep,includedescriptorclasses class com.drift.drop.data.**$$serializer { *; }
-keepclassmembers class com.drift.drop.data.** {
    *** Companion;
}
-keepclasseswithmembers class com.drift.drop.data.** {
    kotlinx.serialization.KSerializer serializer(...);
}

# Ignore optional desktop/reflection references in zxing
-dontwarn com.google.zxing.**
