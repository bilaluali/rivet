//! Promise adapter for values JavaScript hands to native code.
//!
//! `napi::bindgen_prelude::Promise` turns a rejection into
//! `napi::Error::from(JsUnknown)`, which takes a strong `napi_ref` on the
//! rejection value. napi 2 only deletes that reference when the error is
//! converted back into a JavaScript value on the JS thread, and
//! `napi::Error` has no `Drop`. This crate awaits callback promises on Tokio
//! worker threads and only reads the error's `reason`, so the reference was
//! never deleted: every rejected callback kept its error object alive for the
//! life of the process, and through the error's captured stack frames, the
//! closures of the actor that threw.
//!
//! [`CallbackPromise`] behaves like napi's `Promise` (same `then`/`catch`
//! chaining, same status and reason on rejection) but never references the
//! rejection value.

use std::ffi::CStr;
use std::future::Future;
use std::pin::Pin;
use std::ptr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll};

use napi::bindgen_prelude::FromNapiValue;
use napi::{Error, JsUnknown, NapiValue, Result, Status, check_status, sys};
use tokio::sync::oneshot::{Receiver, Sender, channel};

const THEN: &CStr = c"then";
const CATCH: &CStr = c"catch";

pub struct CallbackPromise<T> {
	settled: Receiver<Result<T>>,
	aborted: Arc<AtomicBool>,
}

/// Shared by the fulfillment and rejection handlers. Exactly one of them runs,
/// and it takes ownership.
type Settle<T> = (Sender<Result<T>>, Arc<AtomicBool>);

impl<T> Drop for CallbackPromise<T> {
	fn drop(&mut self) {
		self.aborted.store(true, Ordering::SeqCst);
	}
}

impl<T: FromNapiValue> FromNapiValue for CallbackPromise<T> {
	unsafe fn from_napi_value(env: sys::napi_env, napi_val: sys::napi_value) -> Result<Self> {
		let mut then = ptr::null_mut();
		check_status!(
			unsafe { sys::napi_get_named_property(env, napi_val, THEN.as_ptr(), &mut then) },
			"Failed to get then function"
		)?;

		let (tx, rx) = channel();
		let aborted = Arc::new(AtomicBool::new(false));
		let settle: *mut Settle<T> = Box::into_raw(Box::new((tx, aborted.clone())));

		let mut on_fulfilled = ptr::null_mut();
		check_status!(
			unsafe {
				sys::napi_create_function(
					env,
					THEN.as_ptr(),
					THEN.count_bytes(),
					Some(on_fulfilled_callback::<T>),
					settle.cast(),
					&mut on_fulfilled,
				)
			},
			"Failed to create then callback"
		)?;
		let mut promise_after_then = ptr::null_mut();
		check_status!(
			unsafe {
				sys::napi_call_function(
					env,
					napi_val,
					then,
					1,
					[on_fulfilled].as_ptr(),
					&mut promise_after_then,
				)
			},
			"Failed to call then method"
		)?;

		let mut catch = ptr::null_mut();
		check_status!(
			unsafe {
				sys::napi_get_named_property(env, promise_after_then, CATCH.as_ptr(), &mut catch)
			},
			"Failed to get catch function"
		)?;
		let mut on_rejected = ptr::null_mut();
		check_status!(
			unsafe {
				sys::napi_create_function(
					env,
					CATCH.as_ptr(),
					CATCH.count_bytes(),
					Some(on_rejected_callback::<T>),
					settle.cast(),
					&mut on_rejected,
				)
			},
			"Failed to create catch callback"
		)?;
		check_status!(
			unsafe {
				sys::napi_call_function(
					env,
					promise_after_then,
					catch,
					1,
					[on_rejected].as_ptr(),
					ptr::null_mut(),
				)
			},
			"Failed to call catch method"
		)?;

		Ok(Self {
			settled: rx,
			aborted,
		})
	}
}

impl<T> Future for CallbackPromise<T> {
	type Output = Result<T>;

	fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
		Pin::new(&mut self.settled).poll(cx).map(|settled| {
			settled
				.map_err(|error| Error::new(Status::GenericFailure, error.to_string()))
				.and_then(|result| result)
		})
	}
}

/// Reads the single argument and the [`Settle`] box of a settlement handler.
/// Returns `None` once the Rust side stopped waiting.
unsafe fn take_settlement<T>(
	env: sys::napi_env,
	info: sys::napi_callback_info,
) -> Option<(sys::napi_value, Sender<Result<T>>)> {
	let mut argc = 1;
	let mut argv = [ptr::null_mut()];
	let mut data = ptr::null_mut();
	let status = unsafe {
		sys::napi_get_cb_info(
			env,
			info,
			&mut argc,
			argv.as_mut_ptr(),
			ptr::null_mut(),
			&mut data,
		)
	};
	debug_assert_eq!(
		status,
		sys::Status::napi_ok,
		"failed to read promise settlement callback info"
	);
	if data.is_null() {
		return None;
	}
	let (sender, aborted) = *unsafe { Box::from_raw(data.cast::<Settle<T>>()) };
	if aborted.load(Ordering::SeqCst) {
		return None;
	}
	Some((argv[0], sender))
}

unsafe extern "C" fn on_fulfilled_callback<T: FromNapiValue>(
	env: sys::napi_env,
	info: sys::napi_callback_info,
) -> sys::napi_value {
	if let Some((value, sender)) = unsafe { take_settlement::<T>(env, info) } {
		// Sending only fails when the receiver is gone, and then nobody is
		// waiting for the value.
		let _ = sender.send(unsafe { T::from_napi_value(env, value) });
	}
	ptr::null_mut()
}

unsafe extern "C" fn on_rejected_callback<T>(
	env: sys::napi_env,
	info: sys::napi_callback_info,
) -> sys::napi_value {
	if let Some((reason, sender)) = unsafe { take_settlement::<T>(env, info) } {
		let _ = sender.send(Err(Error::new(Status::GenericFailure, unsafe {
			rejection_message(env, reason)
		})));
	}
	ptr::null_mut()
}

/// Stringifies a rejection value the way `napi::Error::from(JsUnknown)` does,
/// without keeping the value alive.
unsafe fn rejection_message(env: sys::napi_env, reason: sys::napi_value) -> String {
	let message = unsafe { JsUnknown::from_raw_unchecked(env, reason) }
		.coerce_to_string()
		.and_then(|message| message.into_utf8())
		.and_then(|message| message.into_owned());
	match message {
		Ok(message) => message,
		Err(_) => {
			// A throwing `toString` leaves its exception pending. Clear it so
			// it does not surface as an unrelated unhandled rejection.
			let mut pending = false;
			let status = unsafe { sys::napi_is_exception_pending(env, &mut pending) };
			if status == sys::Status::napi_ok && pending {
				let mut exception = ptr::null_mut();
				unsafe { sys::napi_get_and_clear_last_exception(env, &mut exception) };
			}
			String::new()
		}
	}
}
