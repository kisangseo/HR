import base64
import unittest
from datetime import datetime, timedelta, timezone
from unittest.mock import MagicMock, patch
from urllib.parse import parse_qs, urlsplit

import app


class DocumentTests(unittest.TestCase):
    def setUp(self):
        self.cursor = MagicMock()
        self.blob = 'https://example.blob.core.windows.net/hr/File%20A.pdf?sig=expired'
        self.row = [self.blob] + [None] * 11
        self.cursor.execute.return_value.fetchone.return_value = self.row
        self.cursor.execute.return_value.fetchall.return_value = []
        db = MagicMock()
        db.return_value.__enter__.return_value.cursor.return_value = self.cursor
        config = patch.multiple(app, get_sql_connection=db, AZURE_STORAGE_ACCOUNT_NAME='example',
                                AZURE_STORAGE_CONTAINER_NAME='hr', AZURE_STORAGE_SAS_TTL_MINUTES=10,
                                AZURE_STORAGE_ACCOUNT_KEY=base64.b64encode(b'x'*32).decode())
        config.start()
        self.addCleanup(config.stop)
        self.url = app._download_links(8, app._current_documents(self.row, {}))[0]['url']

    def click(self, url):
        result = {}
        def start(status, headers):
            result.update(status=status, headers=dict(headers))
        app.app({'PATH_INFO': urlsplit(url).path, 'QUERY_STRING': urlsplit(url).query}, start)
        return result

    def test_resigns_after_expiry(self):
        self.assertNotIn('sig=', self.url)
        now = datetime.now(timezone.utc).replace(microsecond=0)
        for minutes in (0, 65):
            when = now + timedelta(minutes=minutes)
            with patch.object(app, 'datetime') as clock, patch.object(app.time, 'time', return_value=when.timestamp()):
                clock.now.return_value = when
                response = self.click(self.url)
            self.assertEqual(response['status'], '302 Found')
            self.assertIn('no-store', response['headers']['Cache-Control'])
            target = urlsplit(response['headers']['Location'])
            self.assertEqual(target.path, '/hr/File%20A.pdf')
            params = parse_qs(target.query)
            self.assertEqual(params['sp'], ['r'])
            self.assertNotEqual(params['sig'], ['expired'])
            self.assertEqual(datetime.fromisoformat(params['se'][0].replace('Z','+00:00')), when + timedelta(minutes=10))

    def test_invalid_and_removed(self):
        self.assertEqual(self.click(self.url.replace('id=8', 'id=9'))['status'], '404 Not Found')
        with patch.object(app.time, 'time', return_value=app.time.time()+17*3600):
            self.assertEqual(self.click(self.url)['status'], '404 Not Found')
        self.row[0] = None
        self.assertEqual(self.click(self.url)['status'], '404 Not Found')

    def test_uploaded_resume_and_multiple_files(self):
        self.row[4] = app.json.dumps([self.blob.replace('File','First'), self.blob.replace('File','Second')])
        docs = app._current_documents(self.row, {'resume':self.blob.replace('File','Resume')})
        self.assertEqual([d['label'] for d in docs], ['Initial Application','Resume','Driver License','Driver License'])

    def test_other_container_rejected(self):
        with self.assertRaises(ValueError):
            app.build_read_sas_url(self.blob.replace('/hr/', '/private/'))

    def test_list_and_http_handler(self):
        row = [8, '2026-12-16', 'Example Person', 'example@example.org', '', 'Clerk', '[]',
               'Interest Submitted', 'form', None] + self.row + [False, False]
        self.cursor.execute.return_value.fetchall.side_effect = [[row], [], []]
        with patch.object(app, 'generate_blob_sas') as signer:
            data = app.query_applicants({})
            signer.assert_not_called()
        self.assertNotIn('sig=', app.json.dumps(data))
        handler = MagicMock()
        handler.path = data[0]['documents'][0]['url']
        app.Handler.do_GET(handler)
        handler.send_response.assert_called_once_with(302)
        handler.send_header.assert_any_call('Cache-Control', 'private, no-store')
