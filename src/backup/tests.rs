use super::*;

#[test]
fn a_preview_follows_the_changes_after_the_backup() {
    let put = |k: &str| Op::Put(k.into(), b"{}".to_vec());
    let mut names = BTreeSet::from(["old".to_string(), "kept".to_string()]);
    let first = [put("m/collection/new"), put("m/aliases"), put("m/account/user/x"), put("p/1")];
    follow_names(&mut names, &first);
    follow_names(&mut names, &[Op::Delete(b"m/collection/old".to_vec()), put("m/collection/kept")]);
    assert_eq!(names.into_iter().collect::<Vec<_>>(), ["kept", "new"]);
}

#[test]
fn contents_do_not_depend_on_the_files() {
    let dir = tempfile::tempdir().unwrap();
    let put = |k: &[u8], v: &str| Op::Put(k.to_vec(), v.into());
    let point = |n: u64, id: u8| [b"p/".as_slice(), &n.to_be_bytes(), &[id]].concat();
    let write = |name: &str, ops: &[Op]| {
        let mut delta = Delta::new();
        ops.iter().for_each(|o| remember(&mut delta, o));
        write_segment(dir.path(), name, &[], &delta).unwrap();
    };
    let meta = [put(b"m/collection/a", "{\"number\":1}"), put(b"m/aliases", "{}")];
    write("one", &[&meta[..], &[put(&point(1, 1), "x"), put(&point(1, 2), "old")]].concat());
    write("two", &[put(&point(1, 2), "y"), put(&point(1, 3), "z"), Op::Delete(point(1, 1))]);
    write("all", &[&meta[..], &[put(&point(1, 2), "y"), put(&point(1, 3), "z")]].concat());
    write("bad", &[&meta[..], &[put(&point(1, 2), "y"), put(&point(1, 3), "?")]].concat());
    let of = |files: &[&str]| {
        let files: Vec<String> = files.iter().map(|f| f.to_string()).collect();
        contents_of(dir.path(), &files, &mut |_| Ok(())).unwrap()
    };
    let whole = of(&["all"]);
    assert_eq!(whole.collections["a"].points, 2);
    assert_eq!(difference(&whole, &of(&["one", "two"])), None);
    assert!(difference(&whole, &of(&["bad"])).unwrap().contains("different"));
    assert!(difference(&whole, &of(&["one"])).is_some());
    assert!(difference(&whole, &of(&["two"])).unwrap().contains("missing"));
}
