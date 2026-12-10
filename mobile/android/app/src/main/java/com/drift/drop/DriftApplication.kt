package com.drift.drop

import android.app.Application
import android.content.ComponentCallbacks2
import com.drift.drop.data.DriftRepository
import com.drift.drop.service.DropTransferService

class DriftApplication : Application() {
    lateinit var repository: DriftRepository
        private set

    override fun onCreate() {
        super.onCreate()
        DropTransferService.ensureNotificationChannel(this)
        repository = DriftRepository(this).apply { init() }
    }

    override fun onTrimMemory(level: Int) {
        super.onTrimMemory(level)
        if (level >= ComponentCallbacks2.TRIM_MEMORY_UI_HIDDEN && ::repository.isInitialized) {
            repository.trimMemory()
        }
    }
}
