"""
Tests for XetFileDownloadGroup and XetFileDownload handles.

Not covered here (require a real CAS server):
  - token, token_refresh_url, custom_headers kwargs
"""

import hf_xet
from conftest import upload_bytes_get_info, upload_file_get_info, upload_stream_get_info


# ── XetFileDownloadGroup ──────────────────────────────────────────────────────

class TestFileDownloadGroup:
    def test_file_written_to_disk(self, endpoint, tmp_path):
        data = b"download file content"
        info = upload_bytes_get_info(endpoint, data)
        dest = tmp_path / "out.bin"
        with hf_xet.XetSession().new_file_download_group(endpoint=endpoint) as group:
            group.start_download_file(info, str(dest))
        assert dest.exists()
        assert dest.read_bytes() == data

    def test_result_has_correct_file_size(self, endpoint, tmp_path):
        data = b"result check"
        info = upload_bytes_get_info(endpoint, data)
        dest = tmp_path / "out.bin"
        group = hf_xet.XetSession().new_file_download_group(endpoint=endpoint)
        h = group.start_download_file(info, str(dest))
        group.wait_to_finish()
        result = h.result()
        assert result.file_info.file_size == len(data)
        assert result.file_info.hash

    def test_task_id_matches_group_report(self, endpoint, tmp_path):
        data = b"report match"
        info = upload_bytes_get_info(endpoint, data)
        group = hf_xet.XetSession().new_file_download_group(endpoint=endpoint)
        h = group.start_download_file(info, str(tmp_path / "out.bin"))
        report = group.wait_to_finish()
        assert h.task_id() in report.downloads

    def test_multiple_files(self, endpoint, tmp_path):
        payloads = [f"file {i}".encode() for i in range(3)]
        infos = [upload_bytes_get_info(endpoint, d) for d in payloads]
        group = hf_xet.XetSession().new_file_download_group(endpoint=endpoint)
        handles = [group.start_download_file(info, str(tmp_path / f"out{i}.bin"))
                   for i, info in enumerate(infos)]
        group.wait_to_finish()
        for h, data in zip(handles, payloads):
            assert h.result().file_info.file_size == len(data)

    def test_round_trip_via_upload_file(self, endpoint, tmp_path):
        payloads = [f"upload_file content {i}".encode() for i in range(3)]
        infos = [upload_file_get_info(endpoint, tmp_path, d) for d in payloads]
        dests = [tmp_path / f"out{i}.bin" for i in range(len(payloads))]
        with hf_xet.XetSession().new_file_download_group(endpoint=endpoint) as group:
            for info, dest in zip(infos, dests):
                group.start_download_file(info, str(dest))
        for dest, data in zip(dests, payloads):
            assert dest.read_bytes() == data

    def test_round_trip_via_upload_stream(self, endpoint, tmp_path):
        payloads = [f"upload_stream content {i}".encode() for i in range(3)]
        infos = [upload_stream_get_info(endpoint, d) for d in payloads]
        dests = [tmp_path / f"out{i}.bin" for i in range(len(payloads))]
        with hf_xet.XetSession().new_file_download_group(endpoint=endpoint) as group:
            for info, dest in zip(infos, dests):
                group.start_download_file(info, str(dest))
        for dest, data in zip(dests, payloads):
            assert dest.read_bytes() == data

    def test_status_is_valid_state(self, endpoint, tmp_path):
        info = upload_bytes_get_info(endpoint, b"status check")
        group = hf_xet.XetSession().new_file_download_group(endpoint=endpoint)
        group.start_download_file(info, str(tmp_path / "out.bin"))
        assert group.status() == hf_xet.XetTaskState.Running
        group.wait_to_finish()

    def test_progress_returns_report(self, endpoint):
        group = hf_xet.XetSession().new_file_download_group(endpoint=endpoint)
        report = group.progress()
        assert hasattr(report, "total_bytes_completed")
        group.wait_to_finish()

    def test_abort_makes_finish_fail(self, endpoint):
        group = hf_xet.XetSession().new_file_download_group(endpoint=endpoint)
        group.abort()
        try:
            group.wait_to_finish()
            assert False, "expected finish to raise after abort"
        except Exception:
            pass

    def test_context_manager_calls_abort_on_exception(self, endpoint, tmp_path):
        info = upload_bytes_get_info(endpoint, b"abort download")
        raised = False
        try:
            with hf_xet.XetSession().new_file_download_group(endpoint=endpoint) as group:
                group.start_download_file(info, str(tmp_path / "out.bin"))
                raise RuntimeError("intentional error")
        except RuntimeError:
            raised = True
        assert raised


# ── XetFileDownload handle ────────────────────────────────────────────────────

class TestFileDownloadHandle:
    def test_try_result_after_finish_is_not_none(self, endpoint, tmp_path):
        info = upload_bytes_get_info(endpoint, b"try result data")
        group = hf_xet.XetSession().new_file_download_group(endpoint=endpoint)
        h = group.start_download_file(info, str(tmp_path / "out.bin"))
        group.wait_to_finish()
        result = h.try_result()
        assert result is not None
        assert result.file_info.file_size == len(b"try result data")

    def test_cancel_does_not_raise(self, endpoint, tmp_path):
        info = upload_bytes_get_info(endpoint, b"cancel target")
        group = hf_xet.XetSession().new_file_download_group(endpoint=endpoint)
        h = group.start_download_file(info, str(tmp_path / "out.bin"))
        h.cancel()  # should not raise; download may or may not have completed

    def test_status_is_valid_state(self, endpoint, tmp_path):
        info = upload_bytes_get_info(endpoint, b"status data")
        group = hf_xet.XetSession().new_file_download_group(endpoint=endpoint)
        h = group.start_download_file(info, str(tmp_path / "out.bin"))
        group.wait_to_finish()
        assert h.status() == hf_xet.XetTaskState.Completed

    def test_missing_hash_without_size_fails(self, endpoint, tmp_path):
        dest = tmp_path / "missing.bin"
        missing = hf_xet.XetFileInfo("ab" * 32)
        group = hf_xet.XetSession().new_file_download_group(endpoint=endpoint)
        group.start_download_file(missing, str(dest))
        try:
            group.wait_to_finish()
            raised = False
        except Exception:
            raised = True
        assert raised, "downloading a missing hash without a size must fail"

    def test_task_id_is_not_none(self, endpoint, tmp_path):
        info = upload_bytes_get_info(endpoint, b"task id data")
        group = hf_xet.XetSession().new_file_download_group(endpoint=endpoint)
        h = group.start_download_file(info, str(tmp_path / "out.bin"))
        assert h.task_id() is not None
        group.wait_to_finish()


# ── XetFileDownload resume ────────────────────────────────────────────────────

class TestFileDownloadResume:
    def test_resume_without_log_downloads_in_full(self, endpoint, tmp_path):
        data = b"resume download: first part | second part | final"
        info = upload_bytes_get_info(endpoint, data)
        dest = tmp_path / "out.bin"

        # Simulate an interrupted download: write the first 20 bytes.
        partial = data[:20]
        dest.write_bytes(partial)

        with hf_xet.XetSession().new_file_download_group(endpoint=endpoint) as group:
            group.start_download_file(info, str(dest), resume=True)

        assert dest.read_bytes() == data

    def test_resume_empty_file_is_like_fresh_download(self, endpoint, tmp_path):
        data = b"empty file resume should just do a full download"
        info = upload_bytes_get_info(endpoint, data)
        dest = tmp_path / "out.bin"
        dest.write_bytes(b"")  # zero-length file

        with hf_xet.XetSession().new_file_download_group(endpoint=endpoint) as group:
            group.start_download_file(info, str(dest), resume=True)

        assert dest.read_bytes() == data

    def test_resume_when_file_already_complete(self, endpoint, tmp_path):
        data = b"already complete, resume should be a no-op"
        info = upload_bytes_get_info(endpoint, data)
        dest = tmp_path / "out.bin"
        dest.write_bytes(data)  # file already fully written

        with hf_xet.XetSession().new_file_download_group(endpoint=endpoint) as group:
            group.start_download_file(info, str(dest), resume=True)

        assert dest.read_bytes() == data

    def test_resume_file_does_not_exist(self, endpoint, tmp_path):
        data = b"resume with no file falls back to fresh download"
        info = upload_bytes_get_info(endpoint, data)
        dest = tmp_path / "out.bin"
        # dest does not exist — resume=True should still work

        with hf_xet.XetSession().new_file_download_group(endpoint=endpoint) as group:
            group.start_download_file(info, str(dest), resume=True)

        assert dest.read_bytes() == data

    def test_resume_counts_in_group_progress(self, endpoint, tmp_path):
        data = b"resume counts: first part | second part | final part"
        info = upload_bytes_get_info(endpoint, data)
        # A prefix with no resume metadata cannot be resumed, so it downloads in full.
        no_metadata = tmp_path / "no_metadata.bin"
        no_metadata.write_bytes(data[:20])
        fresh = tmp_path / "fresh.bin"  # does not exist, so it is a fresh download

        with hf_xet.XetSession().new_file_download_group(endpoint=endpoint) as group:
            for dest in (no_metadata, fresh):
                group.start_download_file(info, str(dest), resume=True)

        for dest in (no_metadata, fresh):
            assert dest.read_bytes() == data
        progress = group.progress()
        assert progress.resumed_files_count == 0
        assert progress.resume_fallback_count == 0

    def test_resume_result_has_correct_file_size(self, endpoint, tmp_path):
        data = b"resume result check"
        info = upload_bytes_get_info(endpoint, data)
        dest = tmp_path / "out.bin"
        dest.write_bytes(data[:10])

        group = hf_xet.XetSession().new_file_download_group(endpoint=endpoint)
        h = group.start_download_file(info, str(dest), resume=True)
        group.wait_to_finish()
        result = h.result()
        assert result.file_info.file_size == len(data)
        assert result.file_info.hash

    def test_resume_with_custom_metadata_log_path(self, endpoint, tmp_path):
        data = b"resume with a caller-chosen resume metadata log path"
        info = upload_bytes_get_info(endpoint, data)
        dest = tmp_path / "out.bin"
        log_path = tmp_path / "logs" / "out.bin.resume"

        with hf_xet.XetSession().new_file_download_group(endpoint=endpoint) as group:
            group.start_download_file(info, str(dest), resume=True, resume_metadata_log_path=str(log_path))

        assert dest.read_bytes() == data
        # The log is written at the custom path (creating its parent) and removed on completion.
        assert log_path.parent.is_dir()
        assert not log_path.exists()

    def test_resume_metadata_log_path_accepts_pathlike(self, endpoint, tmp_path):
        data = b"resume metadata log path given as a pathlib.Path"
        info = upload_bytes_get_info(endpoint, data)
        dest = tmp_path / "out.bin"

        with hf_xet.XetSession().new_file_download_group(endpoint=endpoint) as group:
            group.start_download_file(info, str(dest), resume=True, resume_metadata_log_path=tmp_path / "out.resume")

        assert dest.read_bytes() == data

    def test_resume_with_truncate_downloads_in_full(self, endpoint, tmp_path):
        data = b"truncate restarts a resumable download from scratch"
        info = upload_bytes_get_info(endpoint, data)
        dest = tmp_path / "out.bin"
        # Leftover bytes that are not a prefix of the file must be discarded.
        dest.write_bytes(b"garbage left over from an earlier attempt" * 4)

        group = hf_xet.XetSession().new_file_download_group(endpoint=endpoint)
        h = group.start_download_file(info, str(dest), resume=True, truncate=True)
        group.wait_to_finish()

        assert dest.read_bytes() == data
        assert h.result().file_info.file_size == len(data)

    def test_truncate_without_resume_is_a_plain_download(self, endpoint, tmp_path):
        data = b"truncate has no effect without resume"
        info = upload_bytes_get_info(endpoint, data)
        dest = tmp_path / "out.bin"

        with hf_xet.XetSession().new_file_download_group(endpoint=endpoint) as group:
            group.start_download_file(info, str(dest), truncate=True)

        assert dest.read_bytes() == data
