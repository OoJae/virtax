use protox::prost_reflect::prost_types::FileDescriptorSet;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("cargo::rerun-if-changed=../../worker/bin/proto");
    println!("cargo::rerun-if-changed=../../worker/vmm/proto");
    println!("cargo::rerun-if-changed=../../worker/storage/proto");
    println!("cargo::rerun-if-changed=../../machine/proto");
    let mut files = protox::compile(
        ["virtax/worker/reach.proto", "virtax/worker/workers.proto"],
        [
            "../../worker/bin/proto",
            "../../worker/vmm/proto",
            "../../worker/storage/proto",
            "../../machine/proto",
        ],
    )?;
    only_go_on(&mut files);
    tonic_prost_build::configure().compile_fds(files)?;
    Ok(())
}

/// Leaves of what workers say to each other only what a control node says to
/// one, and of the files only the two.
fn only_go_on(files: &mut FileDescriptorSet) {
    const MESSAGES: [&str; 3] = ["GoOnRequest", "GoOnAnswer", "StandsBy"];
    files.file.retain(|file| file.package() == "virtax.worker");
    for file in &mut files.file {
        if file.name() != "virtax/worker/workers.proto" {
            continue;
        }
        file.dependency.clear();
        file.enum_type.clear();
        file.source_code_info = None;
        file.message_type
            .retain(|message| MESSAGES.contains(&message.name()));
        for service in &mut file.service {
            service.method.retain(|method| method.name() == "GoOn");
        }
    }
}
