//! rtl_433's device models sorted into classes, to tell which captures may be hidden at all: only
//! devices that measure (weather and similar sensors, tyre pressure sensors, meters), never ones a
//! person presses (remote controls, keyfobs, switches, doorbells) and no alarm system devices
//! (rtl_433 reports an alarm system's keyfob under the same model as its door contacts).
//!
//! The table covers every model rtl_433 [TABLE_VERSION] can print for pulse data, where only OOK
//! decoders run ([super::ook]): testdata/rtl433/ook-models-25.12.txt, written by
//! scripts/rtl433_models.py from the rtl_433 source; a test keeps the two equal. Each decoder's
//! name, documentation and checks decided its class. A decoder that leaves a device's purpose
//! between measuring and switching (thermostats, heating and spa controls), or that is generic
//! (a radio library's protocol, a sensor without a brand or a checksum), puts its model in
//! [DeviceClass::Other]. A model the table does not list has no class ([class_of] gives None).
//!
//! A class is no verdict on a message: rtl_433's decoders also put labels on noise and on foreign
//! signals (keyfobs among them), and several decoders of filterable models check no checksum. So
//! a message counts only by rules beyond its class ([super::rules]).

use super::rtl433::Version;

/// The rtl_433 release the table was made for. A newer one can add models (not in the table, so
/// without a class) and can widen what a known model covers, which the table cannot know.
pub const TABLE_VERSION: Version = Version { year: 25, month: 12 };

/// What kind of device an rtl_433 model is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeviceClass {
    /// Weather, temperature, humidity, rain, wind, UV, soil, pool and cooking sensors.
    Sensor,
    /// Tyre pressure sensors.
    Tpms,
    /// Utility meters, energy and power monitors, tank level and battery monitors.
    Meter,
    /// Alarm system devices: door and window contacts, motion and leak detectors, keypads,
    /// keyfobs.
    Security,
    /// Remote controls, keyfobs, garage and gate openers, wireless switches, doorbell buttons.
    Remote,
    /// Neither of the above, or left open by its decoder (see the module doc).
    Other,
}

impl DeviceClass {
    /// Whether captures of this class may be hidden: devices that measure, never ones a person
    /// presses or alarm system devices.
    pub fn is_filterable(self) -> bool {
        matches!(self, DeviceClass::Sensor | DeviceClass::Tpms | DeviceClass::Meter)
    }

    /// What kind of device the class is, as the detail panel names it.
    pub fn label(self) -> &'static str {
        match self {
            DeviceClass::Sensor => "sensor",
            DeviceClass::Tpms => "tyre pressure sensor",
            DeviceClass::Meter => "meter",
            DeviceClass::Security => "alarm system device",
            DeviceClass::Remote => "remote",
            DeviceClass::Other => "unclassified device",
        }
    }
}

/// The class of an rtl_433 `model`; None for a model the table does not list (from a newer
/// rtl_433, or renamed), which must stay visible.
pub fn class_of(model: &str) -> Option<DeviceClass> {
    TABLE.iter().find(|(_, models)| models.contains(&model)).map(|&(class, _)| class)
}

const TABLE: &[(DeviceClass, &[&str])] = &[
    (DeviceClass::Sensor, SENSORS),
    (DeviceClass::Tpms, TPMS),
    (DeviceClass::Meter, METERS),
    (DeviceClass::Security, SECURITY),
    (DeviceClass::Remote, REMOTES),
    (DeviceClass::Other, OTHER),
];

const SENSORS: &[&str] = &[
    "Acurite-00275rm", "Acurite-00276rm", "Acurite-01185M", "Acurite-3n1", "Acurite-515",
    "Acurite-590TX", "Acurite-5n1", "Acurite-6045M", "Acurite-606TX", "Acurite-609TXC",
    "Acurite-986", "Acurite-Atlas", "Acurite-Leak", "Acurite-Rain", "Acurite-Rain899",
    "Acurite-Tower", "Alecto-WS1200v1", "Alecto-WS1200v2", "AlectoV1-Rain", "AlectoV1-Temperature",
    "AlectoV1-Wind", "AmbientWeather-TX8300", "Ambientweather-F007TH", "Atech-WS308",
    "Auriol-AFT77B2", "Auriol-AFW2A1", "Auriol-AHFL", "Auriol-HG02832", "Baldr-E0666TH",
    "Basics-Meat", "Bresser-3CH", "Bresser-ST1005H", "BurnhardBBQ", "Calibeur-RF104",
    "Companion-WTR001", "Conrad-S3318P", "Cotech-367959", "Digitech-XC0324", "EMOS-E6016",
    "EMOS-E6016R", "Ecowitt-WH53", "Emos-TTX201", "Esperanza-EWS", "Eurochron-EFTH800", "FT-004B",
    "Fineoffset-TelldusProove", "Fineoffset-WH0290", "Fineoffset-WH0530", "Fineoffset-WH1050",
    "Fineoffset-WH2", "Fineoffset-WH24", "Fineoffset-WH25", "Fineoffset-WH2A", "Fineoffset-WH32",
    "Fineoffset-WH32B", "Fineoffset-WH5", "Fineoffset-WH51", "Fineoffset-WH65B",
    "Fineoffset-WHx080", "GT-TMBBQ05", "GT-WT02", "GT-WT03", "Gasmate-BA1008", "Geevon-TX163",
    "Hideki-Rain", "Hideki-TS04", "Hideki-Temperature", "Hideki-Wind", "Homelead-HG9901",
    "Hyundai-WS", "Kedsum-TH", "LaCrosse-TX", "LaCrosse-TX141B", "LaCrosse-TX141Bv2",
    "LaCrosse-TX141Bv3", "LaCrosse-TX141THBv2", "LaCrosse-TX141W", "LaCrosse-WS2310",
    "LaCrosse-WS250019", "LaCrosse-WS3600", "LaCrosse-WS700015", "LaCrosse-WS700016",
    "LaCrosse-WS700020", "LaCrosse-WS700022", "LaCrosse-WS700027", "Maverick-ET73",
    "Maverick-ET73x", "Missil-ML0757", "Nexus-Sauna", "Nexus-T", "Nexus-TH", "Opus-XT300",
    "Oregon-AWR129", "Oregon-BHTR968", "Oregon-BTHGN129", "Oregon-BTHR918", "Oregon-PCR800",
    "Oregon-PCR800a", "Oregon-RGR968", "Oregon-RTGN129", "Oregon-RTGN318", "Oregon-RTGR328N",
    "Oregon-RTHN129", "Oregon-SL109H", "Oregon-THGR122N", "Oregon-THGR228N", "Oregon-THGR328N",
    "Oregon-THGR810", "Oregon-THGR968", "Oregon-THN129", "Oregon-THN132N", "Oregon-THN802",
    "Oregon-THR228N", "Oregon-UV800", "Oregon-UVR128", "Oregon-WGR800", "Oregon-WGR968",
    "Oregon-v1", "Oria-WA150KM", "Philips-AJ7010", "Philips-Temperature", "Prologue-TH",
    "RainPoint-HCS012ARF", "RainPoint-Soil", "Rosenborg-66796", "Rubicson-48659", "Rubicson-48942",
    "Rubicson-Temperature", "Schou-72543", "Solight-TE44", "Springfield-Soil", "TFA-303151",
    "TFA-303221", "TFA-Drop", "TFA-Pool", "TFA-TwinPlus", "Telldus-FT0385R", "Thermopro-TP11",
    "Thermopro-TP12", "Thermor-DG950", "Vauno-EN8822C", "WEC-2103", "WG-PB12V1", "WS2032",
    "WT0124-Pool", "WT450-TH", "inFactory-TH",
];

const TPMS: &[&str] =
    &["EezTire-E618", "GM-Aftermarket", "Schrader", "Schrader-EG53MA4", "Schrader-SMD3MA4", "TyreGuard400"];

/// Utility meters (ERT, Neptune), energy monitors (Oregon CM160/CM180, Blueline, Clipsal, Norgo,
/// Revolt), tank levels (Oil-SonicStd, TS-FT002), a car battery monitor (BM5).
const METERS: &[&str] = &[
    "BM5-v2", "Blueline-PowerCost", "Clipsal-CMR113", "ERT-SCM", "IDM", "NETIDM", "Neptune-R900",
    "Norgo-NGE101", "Oil-SonicStd", "Oregon-CM160", "Oregon-CM180", "Oregon-CM180i", "Revolt-NC5462",
    "Revolt-ZX7717", "SCMplus", "TS-FT002",
];

/// Nexa and Proove: door contacts with an EV1527-like code, which remotes use too. Govee-Water:
/// Govee's decoder prints it for every event of its door contact but "Open".
const SECURITY: &[&str] = &[
    "Chuango-Security", "DSC-Security", "Generic-Motion", "Govee-Contact", "Govee-Water",
    "Honeywell-Security", "Interlogix-Security", "Jasco-Security", "Kerui-Security", "Nexa-Security",
    "Proove-Security", "Risco-RWX95P", "SimpliSafe-Keypad", "SimpliSafe-Sensor", "Visonic-Powercode",
    "X10-Security", "Yale-HSA",
];

/// Keyfobs (HCS200 KeeLoq, Security+, Ford), garage and gate remotes, wireless switches (FS20,
/// Funkbus, KlikAanKlikUit, Waveman, X10), curtain, fan and fireplace remotes, doorbell buttons
/// (Honeywell ActivLink, Quhwa).
const REMOTES: &[&str] = &[
    "Blyss-DC5ukwh", "Cardin-S466", "FS20", "Ford-CarRemote", "Funkbus-Remote", "Generic-Remote",
    "HT680-Remote", "Honeywell-ActivLink", "KlikAanKlikUit-Switch", "Markisol", "Megacode-Remote",
    "Microchip-HCS200", "Proflame2-Remote", "Quhwa-Doorbell", "Regency-Remote", "Secplus-v1",
    "Secplus-v2", "Silvercrest-Remote", "Somfy-RTS", "UniFan-24V", "Waveman-Switch", "X10-RF",
];

/// Thermostats and heating controls (Celsia, FHT, Vaillant, Watts), a spa control unit
/// (Rosstech), bus beacons (IBIS); generic decoders: RadioHead's ASK protocol, which
/// SensibleLiving-Moisture is any RadioHead frame at 1 kbit/s, and Generic-Temperature, which
/// checks no checksum.
const OTHER: &[&str] = &[
    "Celsia-CZC1", "FHT", "Generic-Temperature", "IBIS-Beacon", "RadioHead-ASK", "Rosstech-Spa",
    "SensibleLiving-Moisture", "Vaillant-VRT340f", "Watts-WFHTRF",
];

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;

    /// The models of the fixture for [TABLE_VERSION].
    fn fixture_models() -> Vec<String> {
        let name = format!("testdata/rtl433/ook-models-{TABLE_VERSION}.txt");
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join(name);
        let text = std::fs::read_to_string(path).expect("the fixture of the table's rtl_433 version");
        text.lines().filter(|l| !l.is_empty() && !l.starts_with('#')).map(str::to_string).collect()
    }

    #[test]
    fn the_table_lists_exactly_the_models_of_its_rtl_433_version() {
        let table: Vec<&str> = TABLE.iter().flat_map(|(_, models)| models.iter().copied()).collect();
        let table_set: BTreeSet<&str> = table.iter().copied().collect();
        assert_eq!(table.len(), table_set.len(), "a model is listed twice");
        let fixture = fixture_models();
        let fixture_set: BTreeSet<&str> = fixture.iter().map(String::as_str).collect();
        assert_eq!(table_set, fixture_set);
    }

    #[test]
    fn keyfobs_and_remotes_are_never_filterable() {
        for model in [
            "Microchip-HCS200",
            "Secplus-v1",
            "Secplus-v2",
            "Ford-CarRemote",
            "Generic-Remote",
            "Somfy-RTS",
            "Megacode-Remote",
            "Cardin-S466",
            "HT680-Remote",
            "KlikAanKlikUit-Switch",
            "Markisol",
        ] {
            assert_eq!(class_of(model), Some(DeviceClass::Remote), "{model}");
        }
        assert!(!DeviceClass::Remote.is_filterable());
    }

    #[test]
    fn alarm_system_devices_stay_visible() {
        // Interlogix reports its keyfobs under the same model as its contacts and detectors;
        // Govee prints Govee-Water for its door contact's events too.
        assert_eq!(class_of("Interlogix-Security"), Some(DeviceClass::Security));
        assert_eq!(class_of("Govee-Water"), Some(DeviceClass::Security));
        assert!(!DeviceClass::Security.is_filterable());
    }

    #[test]
    fn generic_decoders_stay_visible() {
        for model in ["Generic-Temperature", "SensibleLiving-Moisture", "RadioHead-ASK"] {
            assert_eq!(class_of(model), Some(DeviceClass::Other), "{model}");
        }
        assert!(!DeviceClass::Other.is_filterable());
    }

    #[test]
    fn common_weather_sensors_are_filterable() {
        for model in [
            "inFactory-TH",
            "Nexus-TH",
            "Acurite-606TX",
            "Bresser-3CH",
            "AmbientWeather-TX8300",
            "WT450-TH",
            "GT-WT02",
            "Springfield-Soil",
        ] {
            assert_eq!(class_of(model), Some(DeviceClass::Sensor), "{model}");
        }
        assert!(DeviceClass::Sensor.is_filterable());
    }

    #[test]
    fn tyre_pressure_sensors_are_filterable() {
        assert_eq!(class_of("Schrader"), Some(DeviceClass::Tpms));
        assert!(DeviceClass::Tpms.is_filterable());
    }

    #[test]
    fn meters_are_filterable() {
        assert_eq!(class_of("ERT-SCM"), Some(DeviceClass::Meter));
        assert!(DeviceClass::Meter.is_filterable());
    }

    #[test]
    fn a_model_outside_the_table_has_no_class() {
        // rtl_433's Honda keyfob decoder is FSK, which pulse data never reaches.
        assert_eq!(class_of("Honda-CarRemote"), None);
        assert_eq!(class_of("Some-Future-Sensor"), None);
        assert_eq!(class_of(""), None);
        assert_eq!(class_of("nexus-th"), None, "models are matched exactly");
    }
}
