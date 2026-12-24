//! The version is written in several files.

#[test]
fn every_file_names_the_same_version() {
    let version = env!("CARGO_PKG_VERSION");
    for (file, text, wanted) in [
        ("docker-compose.yml", include_str!("../docker-compose.yml"), "grauri:VERSION"),
        ("docs/technical.md", include_str!("../docs/technical.md"), "grauri:VERSION copy"),
        ("Chart.yaml", include_str!("../charts/grauri/Chart.yaml"), "appVersion: \"VERSION\""),
        ("Chart.yaml", include_str!("../charts/grauri/Chart.yaml"), "\nversion: VERSION"),
    ] {
        let text = text.replace('\r', "");
        assert!(
            text.contains(&wanted.replace("VERSION", version)),
            "{file} has another version than {version}"
        );
    }
}
