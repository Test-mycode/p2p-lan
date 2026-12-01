//! Thin JNI bridge to the Kotlin VpnService shell.

use anyhow::{Context, Result, anyhow};
use jni::JavaVM;
use jni::objects::{GlobalRef, JClass, JObject, JString, JValue, JValueOwned};
use winit::platform::android::activity::AndroidApp;

const VPN_CLASS: &str = "com.p2plan.P2pVpnService";

pub struct VpnBridge {
    vm: JavaVM,
    activity: GlobalRef,
}

impl VpnBridge {
    pub fn new(app: &AndroidApp) -> Result<Self> {
        // SAFETY: android-activity guarantees these pointers are valid for the
        // lifetime of the AndroidApp handle.
        let vm = unsafe { JavaVM::from_raw(app.vm_as_ptr().cast()) }
            .context("create JavaVM handle")?;
        let env = vm.attach_current_thread().context("attach JNI thread")?;
        let activity = unsafe { JObject::from_raw(app.activity_as_ptr().cast()) };
        let activity = env
            .new_global_ref(activity)
            .context("create global Activity reference")?;
        drop(env);
        Ok(Self { vm, activity })
    }

    fn load_vpn_class<'local>(&self, env: &mut jni::JNIEnv<'local>) -> Result<JClass<'local>> {
        let loader = env
            .call_method(
                self.activity.as_obj(),
                "getClassLoader",
                "()Ljava/lang/ClassLoader;",
                &[],
            )
            .context("get Android class loader")?
            .l()?;
        let name = env.new_string(VPN_CLASS)?;
        let class = env
            .call_method(
                &loader,
                "loadClass",
                "(Ljava/lang/String;)Ljava/lang/Class;",
                &[JValue::Object(&name)],
            )
            .context("load P2pVpnService class")?
            .l()?;
        Ok(JClass::from(class))
    }

    pub fn device_name(&self) -> Result<String> {
        let mut env = self.vm.attach_current_thread().context("attach JNI thread")?;
        let class = self.load_vpn_class(&mut env)?;
        let value = env.call_static_method(
            class,
            "deviceName",
            "(Landroid/content/Context;)Ljava/lang/String;",
            &[JValue::Object(self.activity.as_obj())],
        )?;
        let obj = value.l().context("deviceName returned non-object")?;
        if obj.is_null() {
            anyhow::bail!("deviceName returned null");
        }
        let text: String = env
            .get_string(&JString::from(obj))
            .context("decode deviceName")?
            .into();
        Ok(text)
    }

    pub fn start_consent(
        &self,
        local_ip: &str,
        route: &str,
        prefix: u8,
        mtu: u16,
    ) -> Result<()> {
        let mut env = self.vm.attach_current_thread().context("attach JNI thread")?;
        let ip = env.new_string(local_ip)?;
        let route = env.new_string(route)?;
        let class = self.load_vpn_class(&mut env)?;
        env.call_static_method(
            class,
            "startWithConsent",
            "(Landroid/app/Activity;Ljava/lang/String;Ljava/lang/String;II)V",
            &[
                JValue::Object(self.activity.as_obj()),
                JValue::Object(&ip),
                JValue::Object(&route),
                JValue::Int(prefix.into()),
                JValue::Int(mtu.into()),
            ],
        )?;
        Ok(())
    }

    pub fn poll_fd(&self) -> Result<i32> {
        let mut env = self.vm.attach_current_thread().context("attach JNI thread")?;
        let class = self.load_vpn_class(&mut env)?;
        let value = env.call_static_method(class, "pollFd", "()I", &[])?;
        value.i().context("pollVpn returned non-int")
    }

    pub fn last_error(&self) -> Result<Option<String>> {
        let mut env = self.vm.attach_current_thread().context("attach JNI thread")?;
        let class = self.load_vpn_class(&mut env)?;
        let value = env.call_static_method(class, "lastError", "()Ljava/lang/String;", &[])?;
        let JValueOwned::Object(obj) = value else {
            return Ok(None);
        };
        if obj.is_null() {
            return Ok(None);
        }
        let text: String = env
            .get_string(&JString::from(obj))
            .context("decode VpnService error")?
            .into();
        Ok(Some(text))
    }

    pub fn stop(&self) -> Result<()> {
        let mut env = self.vm.attach_current_thread().context("attach JNI thread")?;
        let class = self.load_vpn_class(&mut env)?;
        env.call_static_method(
            class,
            "stopVpn",
            "(Landroid/app/Activity;)V",
            &[JValue::Object(self.activity.as_obj())],
        )
        .map_err(|err| anyhow!("stop VpnService: {err}"))?;
        Ok(())
    }
}
