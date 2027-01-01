//! Virtual machines that the guest runs itself, on the processors it has here.

use anyhow::Context;
use kvm_bindings::{KVM_STATE_NESTED_GIF_SET, kvm_sregs, nested::KvmNestedStateBuffer};
use kvm_ioctls::VcpuFd;

/// In CR4 on Intel's, and in EFER on AMD's: the guest may run virtual machines.
/// A kernel may set it as soon as its KVM is loaded, and may never run one.
const VMXE: u64 = 1 << 13;
const SVME: u64 = 1 << 12;

/// Whether `vcpu` runs a virtual machine of the guest's own, or has one at hand
/// that it ran. What KVM keeps of it is in no state that [`super::save_processor`]
/// takes: a guest restored from that would find its hypervisor's work gone.
pub fn runs_machine(vcpu: &VcpuFd) -> anyhow::Result<bool> {
    let sregs = vcpu.get_sregs()?;
    if !may_run_one(&sregs) {
        return Ok(false);
    }
    let mut kept = KvmNestedStateBuffer::empty();
    let size = vcpu
        .nested_state(&mut kept)
        .context("KVM does not tell whether the machine runs virtual machines of its own")?;
    Ok(size.is_some() || is_about_to(&sregs, &kept))
}

fn may_run_one(sregs: &kvm_sregs) -> bool {
    sregs.cr4 & VMXE != 0 || sregs.efer & SVME != 0
}

/// Whether the processor is just before or after a run of one on AMD's: the guest
/// has every interrupt held then, and only KVM knows of that.
fn is_about_to(sregs: &kvm_sregs, kept: &KvmNestedStateBuffer) -> bool {
    sregs.efer & SVME != 0 && u32::from(kept.flags) & KVM_STATE_NESTED_GIF_SET == 0
}

#[cfg(test)]
mod tests {
    use kvm_bindings::{
        KVM_STATE_NESTED_FORMAT_SVM, KVM_STATE_NESTED_FORMAT_VMX, Msrs, kvm_msr_entry,
    };
    use kvm_ioctls::Kvm;

    use super::super::cpu;
    use super::*;

    #[test]
    fn only_a_guest_that_switched_it_on_may_run_one() {
        let plain = kvm_sregs {
            cr4: 0x750ef0 & !VMXE,
            efer: 0xd01,
            ..Default::default()
        };
        assert!(!may_run_one(&plain));
        let intel = kvm_sregs {
            cr4: plain.cr4 | VMXE,
            ..plain
        };
        let amd = kvm_sregs {
            efer: plain.efer | SVME,
            ..plain
        };
        assert!(may_run_one(&intel) && may_run_one(&amd));
    }

    #[test]
    fn a_processor_of_amd_s_is_about_to_run_one_while_every_interrupt_is_held() {
        let amd = kvm_sregs {
            efer: SVME,
            ..Default::default()
        };
        let intel = kvm_sregs {
            cr4: VMXE,
            ..Default::default()
        };
        let held = KvmNestedStateBuffer::empty();
        let mut open = KvmNestedStateBuffer::empty();
        open.flags = KVM_STATE_NESTED_GIF_SET as u16;
        assert!(is_about_to(&amd, &held));
        assert!(!is_about_to(&amd, &open));
        assert!(!is_about_to(&intel, &held), "Intel's has no such flag");
    }

    /// On a real vcpu: a guest that only has KVM loaded runs none, and one that
    /// has a virtual machine at hand does.
    #[test]
    #[ignore = "needs /dev/kvm that shows guests virtualization"]
    fn on_kvm_a_processor_runs_one_once_the_guest_has_it_at_hand_and_not_before() {
        /// IA32_VMX_BASIC: its low half is what each VMCS begins with.
        const VMX_BASIC: u32 = 0x480;
        let kvm = Kvm::new().expect("KVM");
        let vm = kvm.create_vm().expect("a VM");
        vm.create_irq_chip().expect("an interrupt chip");
        let vcpu = vm.create_vcpu(0).expect("a processor");
        let cpuid = cpu::cpuid(&kvm, 0, 1).expect("this host's CPUID");
        let has = |function, mask: u32| {
            let mut entries = cpuid.as_slice().iter();
            entries.any(|entry| entry.function == function && entry.ecx & mask != 0)
        };
        let (is_intel, is_amd) = (has(1, 1 << 5), has(0x8000_0001, 1 << 2));
        assert!(is_intel || is_amd, "this host shows guests virtualization");
        vcpu.set_cpuid2(&cpuid).expect("KVM takes it");
        assert!(!runs_machine(&vcpu).expect("told"), "it is switched off");

        let mut sregs = vcpu.get_sregs().expect("its special registers");
        if is_intel {
            sregs.cr4 |= VMXE;
        } else {
            sregs.efer |= SVME;
        }
        vcpu.set_sregs(&sregs).expect("the guest switches it on");
        assert!(!runs_machine(&vcpu).expect("told"), "it runs none yet");

        let mut kept = KvmNestedStateBuffer::empty();
        if is_intel {
            let mut basic = Msrs::from_entries(&[kvm_msr_entry {
                index: VMX_BASIC,
                ..Default::default()
            }])
            .expect("one MSR fits");
            assert_eq!(vcpu.get_msrs(&mut basic).expect("read"), 1);
            let revision = basic.as_slice()[0].data as u32;
            kept.format = KVM_STATE_NESTED_FORMAT_VMX as u16;
            kept.hdr.vmx = Default::default();
            kept.hdr.vmx.vmxon_pa = 0x1000;
            kept.hdr.vmx.vmcs12_pa = 0x2000;
            let mut vmcs = [0; 4096];
            vmcs[..4].copy_from_slice(&revision.to_le_bytes());
            kept.data.vmx.vmcs12 = vmcs;
        } else {
            // Interrupts held, as right before it runs one.
            kept.format = KVM_STATE_NESTED_FORMAT_SVM as u16;
        }
        vcpu.set_nested_state(&kept).expect("the guest has one");
        assert!(runs_machine(&vcpu).expect("told"));
    }
}
