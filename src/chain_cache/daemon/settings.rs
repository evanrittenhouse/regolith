use foundations::settings::settings;

#[settings(impl_default = false)]
#[derive(Default, Copy, PartialEq, Eq)]
pub enum MkfsErofsImageMethod {
    /// Stream layers directly from an OCI registry via `mkfs.erofs --oci`.
    #[serde(rename = "OciStream")]
    OciStream,
    /// Download layer blobs and pipe tar streams into `mkfs.erofs --tar=f`.
    #[default]
    #[serde(rename = "TarStream")]
    TarStream,
}

#[settings]
#[derive(PartialEq, Eq)]
pub struct DaemonSettings {
    /// Method used to invoke `mkfs.erofs` when building layer images.
    #[serde(rename = "mkfserofs-image-method")]
    pub mkfserofs_image_method: MkfsErofsImageMethod,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_to_tar_stream() {
        let settings = DaemonSettings::default();
        assert_eq!(
            settings.mkfserofs_image_method,
            MkfsErofsImageMethod::TarStream
        );
    }

    #[test]
    fn parses_mkfserofs_image_method_from_yaml() {
        let oci: DaemonSettings =
            foundations::settings::from_yaml_str("mkfserofs-image-method: OciStream").unwrap();
        assert_eq!(oci.mkfserofs_image_method, MkfsErofsImageMethod::OciStream);

        let tar: DaemonSettings =
            foundations::settings::from_yaml_str("mkfserofs-image-method: TarStream").unwrap();
        assert_eq!(tar.mkfserofs_image_method, MkfsErofsImageMethod::TarStream);

        let empty: DaemonSettings = foundations::settings::from_yaml_str("{}").unwrap();
        assert_eq!(
            empty.mkfserofs_image_method,
            MkfsErofsImageMethod::TarStream
        );
    }
}
