import struct
import hashlib
import logging
import pefile
import os
import xml.etree.ElementTree as ET
from pathlib import Path
from typing import Optional, TypedDict, Tuple
from asn1crypto import cms, tsp
from datetime import datetime

logger = logging.getLogger(__name__)

class FileFingerprint(TypedDict, total=False):
    """installer executable, immutable traits"""
    file_type: str # exe, pkg, dmg, sh
    hash_type: str
    hash_value: str
    size_bytes: int

# exe properties TODO move to exe submodule

    # VERSIONINFO-derived fields
    pe_product_name: Optional[str]
    pe_product_version: Optional[str]
    # authenticode signature timestamp
    sig_timestamp: Optional[str]


class ScanError(Exception):
    """Raised when fingerprinting or validation fails for a file."""

def _compute_md5(path: Path) -> str:
    hasher = hashlib.md5()
    with path.open("rb") as f:
        while chunk := f.read(65536):
            hasher.update(chunk)
    return hasher.hexdigest()
def _compute_sha1(path: Path) -> str:
    hasher = hashlib.sha1()
    with path.open("rb") as f:
        while chunk := f.read(65536):
            hasher.update(chunk)
    return hasher.hexdigest()
def _compute_sha256(path: Path) -> str:
    hasher = hashlib.sha256()
    with path.open("rb") as f:
        while chunk := f.read(65536):
            hasher.update(chunk)
    return hasher.hexdigest()

_HASH_DISPATCH = {
    "md5": _compute_md5,
    "sha1": _compute_sha1,
    "sha256": _compute_sha256,
}
SUPPORTED_HASH_ALGOS = list(_HASH_DISPATCH.keys())

def _compute_hash(path: Path, algo: str) -> str:
    try:
        fn = _HASH_DISPATCH[algo]
    except KeyError:
        raise ScanError(f"Unsupported hash algorithm: {algo}")
    return fn(path)

def _parse_sidecar_xml(dir_path: Optional[Path] = None, sidecar_file: Optional[Path] = None) -> dict[str, FileFingerprint]:
    prints = {}
    xml_files = []
    xml_files.append(sidecar_file) if sidecar_file else None
    if dir_path:
        for p in dir_path.glob("*.xml"):
            xml_files.append(p)
    for xml_file in xml_files:
        try:
            logger.debug("Parsing XML sidecar file: %s", xml_file)
            tree = ET.parse(xml_file)
            logger.debug("Parsed XML tree: %s", ET.tostring(tree.getroot(), encoding='unicode'))
            root = tree.getroot()
            if root.tag != 'file':
                logger.warning("Unexpected root tag in XML sidecar %s: %s", xml_file, root.tag)
                continue
            filename = root.attrib.get('name')
            md5_hash = root.attrib.get('md5')
            sha1_hash = root.attrib.get('sha1')
            sha256_hash = root.attrib.get('sha256')
            total_size = root.attrib.get('total_size')
            if not filename:
                continue
            fp = FileFingerprint()
            if total_size is not None:
                try:
                    fp['size_bytes'] = int(total_size)
                except ValueError:
                    pass
            if md5_hash:
                fp['hash_type'] = 'md5'
                fp['hash_value'] = md5_hash
            elif sha1_hash:
                fp['hash_type'] = 'sha1'
                fp['hash_value'] = sha1_hash
            elif sha256_hash:
                fp['hash_type'] = 'sha256'
                fp['hash_value'] = sha256_hash
            fp['sig_timestamp'] = root.attrib.get('timestamp')
            prints[filename] = fp

        except ET.ParseError as e:
            logger.warning("Failed to parse XML sidecar %s: %s", xml_file, e)
    return prints

def _parse_sidecar_md5(dir_path: Optional[Path] = None, sidecar_file: Optional[Path] = None) -> dict[str, FileFingerprint]:
    md5_files = []
    prints = {}
    md5_files.append(sidecar_file) if sidecar_file else None
    if dir_path:
        for p in dir_path.glob("*.md5"):
            md5_files.append(p)
    for md5_file in md5_files:
        with md5_file.open("r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                parts = line.split(None, 1)
                if len(parts) != 2:
                    logger.warning("Malformed line in MD5 sidecar %s: %s", md5_file, line)
                    continue
                hash_value, filename = parts
                if len(hash_value) != 32:
                    logger.warning("Invalid MD5 hash in sidecar %s: %s", md5_file, hash_value)
                    continue
                if not filename.endswith('.exe'):
                    continue
                filename = filename.lstrip('*')  # handle common format with '*' before filename
                prints[filename] = FileFingerprint(
                    hash_type="md5",
                    hash_value=hash_value,
                )
    logger.info("Parsed %d hashes from MD5 sidecars", len(prints))
    return prints

def read_sidecars(exe_path: Path) -> dict[str, FileFingerprint]:
    """
    - Look for known sidecar formats adjacent to exe_path
    - Parse those files and construct a synthetic FileFingerprint with any fields it can populate.
    Returns: A dict of FileFingerprint keyed to exe filename.
    """
    dir_path = exe_path.parent if exe_path.is_file() else exe_path
    logger.debug("Reading sidecars in directory: %s", dir_path)
    md5_prints = _parse_sidecar_md5(dir_path = dir_path)
    xml_prints = _parse_sidecar_xml(dir_path = dir_path)
    prints = md5_prints | xml_prints
    return prints

def extract_authenticode_times(pkcs7_der: bytes) -> Tuple[Optional[datetime], Optional[datetime], Optional[datetime]]:
    """
    Returns (signing_time, legacy_timestamp_time, rfc3161_timestamp_time)
    - signing_time:   from main SignerInfo.signed_attrs[signingTime]
    - legacy_timestamp_time:  from countersignature.signed_attrs[signingTime]
    - rfc3161_timestamp_time: from RFC3161 TimeStampToken TSTInfo.genTime
    """
    ci = cms.ContentInfo.load(pkcs7_der)
    if ci['content_type'].native != 'signed_data':
        raise ValueError("Not SignedData")

    sd = ci['content']

    signing_time = None
    legacy_ts_time = None
    rfc3161_ts_time = None

    for si in sd['signer_infos']:
        # 1) simple signingTime on main signer
        sa = si['signed_attrs']
        if sa is not None:
            for attr in sa:
                if attr['type'].dotted == '1.2.840.113549.1.9.5':  # signingTime
                    signing_time = attr['values'][0].native  # datetime

        ua = si['unsigned_attrs']
        if ua is None:
            continue

        for attr in ua:
            # 2) RFC3161 timestamp token
            if attr['type'].dotted == '1.2.840.113549.1.9.16.2.14':
                tst_ci = cms.ContentInfo.load(attr['values'][0].native)
                tst_sd = tst_ci['content']
                econtent = tst_sd['encap_content_info']['content'].native
                tst_info = tsp.TSTInfo.load(econtent)
                rfc3161_ts_time = tst_info['gen_time'].native

            # 3) Legacy Authenticode countersignature
            if attr['type'].dotted == '1.2.840.113549.1.9.6':  # countersignature
                # This is a SET OF SignerInfo
                for cs_si in attr['values']:
                    cs_sa = cs_si['signed_attrs']
                    if cs_sa is None:
                        continue
                    for cs_attr in cs_sa:
                        if cs_attr['type'].dotted == '1.2.840.113549.1.9.5':  # signingTime
                            legacy_ts_time = cs_attr['values'][0].native
    return signing_time, legacy_ts_time, rfc3161_ts_time

def _read_security_pkcs7(exe_path: Path) -> Optional[bytes]:
    """Returns: first WIN_CERTIFICATE PKCS#7 blob"""
    with exe_path.open("rb") as f:
        # DOS header
        mz = f.read(0x40)
        if len(mz) < 0x40 or mz[:2] != b"MZ":
            return None

        e_lfanew = struct.unpack_from("<I", mz, 0x3C)[0]
        f.seek(e_lfanew)

        # PE signature
        if f.read(4) != b"PE\0\0":
            return None

        # COFF header (20 bytes)
        coff = f.read(20)
        if len(coff) < 20:
            return None

        size_opt_hdr = struct.unpack_from("<H", coff, 16)[0]

        # Optional header
        opt = f.read(size_opt_hdr)
        if len(opt) < size_opt_hdr:
            return None

        magic = struct.unpack_from("<H", opt, 0)[0]
        if magic == 0x10B:       # PE32
            dd_offset = 96
        elif magic == 0x20B:     # PE32+
            dd_offset = 112
        else:
            return None

        # NumberOfRvaAndSizes lives immediately before the directory array
        num_dirs = struct.unpack_from("<I", opt, dd_offset - 4)[0]
        if num_dirs <= 4:
            return None

        # Directory entry 4 = IMAGE_DIRECTORY_ENTRY_SECURITY
        sec_va, sec_size = struct.unpack_from("<II", opt, dd_offset + 4 * 8)
        if sec_va == 0 or sec_size < 8:
            return None

        f.seek(sec_va)
        cert_data = f.read(sec_size)

    if len(cert_data) < 8:
        return None

    dw_length, w_revision, w_cert_type = struct.unpack_from("<IHH", cert_data, 0)
    if dw_length < 8 or dw_length > len(cert_data):
        return None

    win_cert = cert_data[:dw_length]
    pkcs7_der = win_cert[8:dw_length]
    return pkcs7_der

def scan_file(
    exe_path: Path,
    *,
    hash_type: Optional[str] = None,
    expected: Optional[FileFingerprint] = None,
    fast: bool = False
) -> FileFingerprint:
    """
    Compute a fingerprint for the given installer executable
        exe_path: Path to the installer executable to fingerprint
        hash_type: hash algorithm to use
        expected: read from metadata sidecar, if any. Used to validate size/hash
        fast: if true, skip hashing and reuse expected hash if present +
            same format as hash_type if hash_type specified
    Returns:
        A FileFingerprint populated from the file on disk
    """

    if not exe_path.is_file():
        raise ScanError(f"Not a regular file: {exe_path}")

    # Resolve hash algorithm: explicit > expected > default.
    if hash_type is None and expected is not None:
        hash_type = expected.get("hash_type")
    if hash_type is None:
        hash_type = SUPPORTED_HASH_ALGOS[0]
    if hash_type is None or hash_type not in SUPPORTED_HASH_ALGOS:
        raise ScanError(f"Unsupported hash algorithm: {hash_type}")

    try:
        stat = exe_path.stat()
    except OSError as exc:
        raise ScanError(f"Failed to stat {exe_path}: {exc}") from exc

    size_bytes = stat.st_size
    pe_product_name = None
    pe_product_version = None
    sig_timestamp = None
    pe = pefile.PE(str(exe_path), fast_load=True)
    try:
        pe_product_name = None
        pe.parse_data_directories(
            directories=[pefile.DIRECTORY_ENTRY['IMAGE_DIRECTORY_ENTRY_RESOURCE']]
        )        
        for fileinfolist in pe.FileInfo:
            for fileinfo in fileinfolist:
                if fileinfo.Key == b'StringFileInfo':
                    for st in fileinfo.StringTable:
                        for entry in st.entries.items():
                            if entry[0].decode('utf-8') == 'ProductName':
                                pe_product_name = entry[1].decode('utf-8').strip()
                            if entry[0].decode('utf-8') == 'ProductVersion':
                                pe_product_version = entry[1].decode('utf-8').strip()

    except Exception as exc:
        raise ScanError(f"Failed to extract VERSIONINFO from {exe_path}: {exc}") from exc

    pkcs7_der = _read_security_pkcs7(exe_path)
    if not pkcs7_der:
        logger.debug("No Authenticode signature found in %s", exe_path)
    else:
        signing_time, legacy_ts_time, rfc3161_ts_time = extract_authenticode_times(pkcs7_der)
        if rfc3161_ts_time is not None:
            sig_timestamp = rfc3161_ts_time.isoformat() + 'Z'
            logger.debug("Using RFC3161 timestamp for %s: %s", exe_path, sig_timestamp)
        elif legacy_ts_time is not None:
            sig_timestamp = legacy_ts_time.isoformat() + 'Z'
            logger.debug("Using legacy timestamp for %s: %s", exe_path, sig_timestamp)
        elif signing_time is not None:
            sig_timestamp = signing_time.isoformat() + 'Z'
            logger.debug("Using signing time for %s: %s", exe_path, sig_timestamp)

    if expected is not None:
        exp_size = expected.get("size_bytes")
        if exp_size is not None and exp_size != size_bytes:
            raise ScanError(
                f"Size mismatch for {exe_path}: expected {exp_size}, got {size_bytes}"
            )
    

    if fast and expected:
        logger.debug("Bypassing hash check in fast mode: %s", exe_path)
        hash_type = expected.get("hash_type")
        hash_value = expected.get("hash_value")
    else:
        hash_value = _compute_hash(exe_path, hash_type)
        exp_type = expected.get("hash_type") if expected else None
        exp_hash = expected.get("hash_value") if expected else None
        if exp_type is not None and exp_type != hash_type:
            raise ScanError(
                f"Hash algorithm mismatch for {exe_path}: expected {exp_type}, using {hash_type}"
            )
        if exp_hash is not None and exp_hash != hash_value:
            raise ScanError(
                f"Hash mismatch for {exe_path}: expected {exp_hash}, got {hash_value}"
            )
    if hash_value is None or hash_type is None:
        raise ScanError(f"Failed to compute hash for {exe_path}")
    fingerprint: FileFingerprint = {
        "hash_type": hash_type,
        "hash_value": hash_value,
        "size_bytes": size_bytes,
        # "pe_product_name": pe_product_name,
        # "pe_product_version": pe_product_version,
        # "sig_timestamp": sig_timestamp,
    }
    return fingerprint

if __name__ == "__main__":
    import argparse
    from . import config, log
    def _parse_args(argv: Optional[list[str]] = None) -> argparse.Namespace:
        parser = argparse.ArgumentParser(
            description="Scan an installer executable and compute its fingerprint",
        )
        parser.add_argument("--config", default="config.toml")
        parser.add_argument(
            "exe_path",
            type=Path,
            help="Path to the installer executable to scan"
        )
        parser.add_argument(
            "--hash",
            choices=SUPPORTED_HASH_ALGOS,
            help=f"Hash algorithm to use (default: {SUPPORTED_HASH_ALGOS[0]})"
        )
        parser.add_argument(
            "--fast",
            action="store_true",
            help="Skip hashing if expected hash is present and matches format"
        )
        return parser.parse_args(argv)

    args = _parse_args()

    SETTINGS = config.load_config(args.config)
    log.setup_logging(SETTINGS)
    logger = logging.getLogger(__name__)    
    exe_files = []
    sidecars = read_sidecars(args.exe_path)

    if args.exe_path.is_dir():
        for p in args.exe_path.glob("*.exe"):
            exe_files.append(p)
    else:
        exe_files.append(args.exe_path)
    for exe_path in exe_files:
        expected = sidecars.get(exe_path.name)
        try:
            actual = scan_file(
                exe_path,
                hash_type=args.hash,
                expected=expected,
                fast=args.fast,
            )
            print(f"Fingerprint for {exe_path}:")
            for k, v in actual.items():
                print(f"  {k}: {v}")
        except ScanError as e:
            print(f"Failed to scan {exe_path}: {e}")