require('dotenv').config();
const express = require('express');
const multer = require('multer');
const { MongoClient, GridFSBucket, ObjectId } = require('mongodb');
const path = require('path');
const { Readable } = require('stream');

const app = express();
const PORT = Number(process.env.PORT || 3000);
const MONGODB_URI = process.env.MONGODB_URI;
const DB_NAME = process.env.MONGODB_DB_NAME || 'habibti';
const UPLOAD_KEY = process.env.UPLOAD_KEY;
const MAX_AUDIO_MB = Number(process.env.MAX_AUDIO_MB || 30);

if (!MONGODB_URI) throw new Error('MONGODB_URI is missing. Add it to .env');
if (!UPLOAD_KEY) throw new Error('UPLOAD_KEY is missing. Add a long random key to .env');

const client = new MongoClient(MONGODB_URI);
let db, bucket;
const storage = multer.memoryStorage();
const upload = multer({
  storage,
  limits: { fileSize: MAX_AUDIO_MB * 1024 * 1024 },
  fileFilter: (_req, file, cb) => {
    if (file.mimetype && file.mimetype.startsWith('audio/')) return cb(null, true);
    cb(new Error('Please upload an audio file.'));
  }
});

app.use(express.static(path.join(__dirname, 'public')));
app.get('/api/health', (_req, res) => res.json({ ok: true }));

app.post('/api/song', (req, res, next) => {
  if (req.get('x-upload-key') !== UPLOAD_KEY) {
    return res.status(401).json({ error: 'مفتاح الرفع غير صحيح' });
  }
  next();
}, upload.single('song'), async (req, res, next) => {
  try {
    if (!req.file) return res.status(400).json({ error: 'لم يتم اختيار ملف صوتي' });
    // Replace previous shared song so every device always receives the latest one.
    const previous = await db.collection('shared_song').findOne({ _id: 'current' });
    if (previous?.fileId) {
      try { await bucket.delete(new ObjectId(previous.fileId)); } catch (_) {}
    }
    const safeName = path.basename(req.file.originalname || 'song').replace(/[^\p{L}\p{N}._ -]/gu, '_');
    const stream = bucket.openUploadStream(safeName, {
      contentType: req.file.mimetype || 'audio/mpeg',
      metadata: { uploadedAt: new Date() }
    });
    await new Promise((resolve, reject) => {
      Readable.from(req.file.buffer).pipe(stream).on('error', reject).on('finish', resolve);
    });
    await db.collection('shared_song').updateOne(
      { _id: 'current' },
      { $set: { fileId: stream.id.toString(), title: safeName, contentType: req.file.mimetype || 'audio/mpeg', updatedAt: new Date() } },
      { upsert: true }
    );
    res.json({ ok: true, title: safeName, url: '/api/song/latest' });
  } catch (err) { next(err); }
});

app.get('/api/song/latest', async (_req, res, next) => {
  try {
    const song = await db.collection('shared_song').findOne({ _id: 'current' });
    if (!song?.fileId) return res.status(404).json({ error: 'No shared song uploaded yet' });
    res.json({ url: '/api/song/file/' + song.fileId, title: song.title || 'أغنيتنا ♡' });
  } catch (err) { next(err); }
});

app.get('/api/song/file/:id', async (req, res, next) => {
  try {
    if (!ObjectId.isValid(req.params.id)) return res.status(404).end();
    const id = new ObjectId(req.params.id);
    const file = await db.collection('songs.files').findOne({ _id: id });
    if (!file) return res.status(404).end();
    res.set({
      'Content-Type': file.contentType || 'audio/mpeg',
      'Content-Length': String(file.length),
      'Cache-Control': 'public, max-age=300',
      'Accept-Ranges': 'none'
    });
    bucket.openDownloadStream(id).on('error', next).pipe(res);
  } catch (err) { next(err); }
});

app.use((err, _req, res, _next) => {
  console.error(err);
  const status = err instanceof multer.MulterError && err.code === 'LIMIT_FILE_SIZE' ? 413 : 500;
  res.status(status).json({ error: status === 413 ? `حجم الأغنية أكبر من ${MAX_AUDIO_MB}MB` : (err.message || 'Server error') });
});

client.connect().then(() => {
  db = client.db(DB_NAME);
  bucket = new GridFSBucket(db, { bucketName: 'songs' });
  app.listen(PORT, () => console.log(`Website running at http://localhost:${PORT}`));
}).catch(err => { console.error('MongoDB connection failed:', err); process.exit(1); });

process.on('SIGINT', async () => { await client.close(); process.exit(0); });
