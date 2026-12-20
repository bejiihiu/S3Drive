//! Names: `U16CStr` from WinFsp to the namespace's logical paths.
//!
//! this module owns the translation and only the translation. the rules for a
//! name (forbidden characters, trailing dots and spaces, device names, segment
//! and path limits, `..`) already live in `s3drive-namespace`, so nothing here
//! invents a second, subtly different validator: convert the UTF-16 buffer,
//! hand the path to the namespace, and map the typed error through
//! [`crate::ntstatus`].
//!
//! the cases this has to get right, all of them testable without mounting:
//! leading separators, `/` and `\` in the same name, the empty root, trailing
//! separators, and the difference between a miss on the last segment and a miss
//! in the middle.
