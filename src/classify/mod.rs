//! Classifying Unknown captures with rtl_433, to tell the ISM traffic that is no keyfob (weather
//! sensors and other OOK devices rtl_433 knows) from the captures worth a closer look. Captures
//! reach rtl_433 as pulse data, so only its OOK decoders run: FSK devices (most TPMS among them)
//! stay unclassified. rtl_433 runs as a separate program; nothing of it is linked in.
//!
//! - [ook]: a capture's level/duration pairs as rtl_433 pulse data (`.ook` text).
//! - [rtl433]: runs rtl_433 on pulse data and reads the messages it decodes.
//! - [mapping]: rtl_433's device models sorted into classes, and which classes may be hidden.
//! - [rules]: when rtl_433's messages for a capture count, so that the capture may be hidden.
//! - [job]: the background thread that runs rtl_433 on captures and judges its messages.

#[allow(dead_code)] // its caller, the app, is not wired in yet
pub mod job;
#[allow(dead_code)] // its caller, the classifier job, is not wired in yet
pub mod mapping;
pub mod ook;
#[allow(dead_code)] // its caller, the classifier job, is not wired in yet
pub mod rtl433;
#[allow(dead_code)] // its caller, the classifier job, is not wired in yet
pub mod rules;
