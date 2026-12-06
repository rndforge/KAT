//! Classifying Unknown captures with rtl_433, to tell the ISM traffic that is no keyfob (weather
//! sensors and other OOK devices rtl_433 knows) from the captures worth a closer look. Captures
//! reach rtl_433 as pulse data, so only its OOK decoders run: FSK devices (most TPMS among them)
//! stay unclassified. rtl_433 runs as a separate program; nothing of it is linked in.
//!
//! - [ook]: a capture's level/duration pairs as rtl_433 pulse data (`.ook` text).

pub mod ook;
