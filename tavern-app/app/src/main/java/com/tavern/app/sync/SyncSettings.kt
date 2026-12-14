package com.tavern.app.sync

import android.content.Context

/**
 * 同步的本地配置：服务地址与令牌。
 *
 * 令牌只在首次配对时输入一次，之后存在 SharedPreferences 里。
 * **令牌不进任何同步包，也不写日志**（数据红线，见《项目规约》第八节）。
 *
 * 地址默认指向经隧道转发到手机的本地端口。手机端只发 HTTP，不需要 SSH 客户端。
 */
class SyncSettings(context: Context) {

    private val prefs = context.getSharedPreferences("stctrl_sync", Context.MODE_PRIVATE)

    /** 服务地址，形如 http://127.0.0.1:8090 。空表示还没配。 */
    var baseUrl: String
        get() = prefs.getString(KEY_URL, "") ?: ""
        set(v) = prefs.edit().putString(KEY_URL, v.trim()).apply()

    /** 配对令牌。空表示还没配。 */
    var token: String
        get() = prefs.getString(KEY_TOKEN, "") ?: ""
        set(v) = prefs.edit().putString(KEY_TOKEN, v.trim()).apply()

    val isConfigured: Boolean get() = baseUrl.isNotBlank() && token.isNotBlank()

    fun clearToken() {
        prefs.edit().remove(KEY_TOKEN).apply()
    }

    /** 造一个可用客户端；未配置时返回 null。 */
    fun client(): SyncClient? =
        if (!isConfigured) null else SyncClient(baseUrl.trimEnd('/'), token)

    companion object {
        private const val KEY_URL = "baseUrl"
        private const val KEY_TOKEN = "token"

        /** 经隧道转发到手机的默认地址，用户可改。 */
        const val DEFAULT_URL = "http://127.0.0.1:8090"
    }
}
