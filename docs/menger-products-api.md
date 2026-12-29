# ربط منتجات «نسمة طفل» من المنجر

المنجر يرسل إلى أنيق مباشرة (خادم إلى خادم). الربط يعمل على متجر `nasmat-tifl` فقط، وأي متجر آخر يُرفض (403).

- **العنوان:** `https://inqaa-production.up.railway.app/api/menger/products`
- **المفتاح:** الترويسة `X-Menger-Key`. قيمتها نفس مفتاح رسائل التجهيز `INQAA_MESSAGE_KEY` المحفوظ في الطرفين. إذا أُضيف `INQAA_PRODUCTS_KEY` في أنيق (24 حرفاً أو أكثر) يصبح هو المطلوب للمنتجات.
- **المعرّف:** `menger_product_id` هو `products.id` في المنجر. أنيق يعطي رمزه (`P001`) تلقائياً ويرجعه بالرد.

| العملية | الطلب |
|---|---|
| إنشاء | `POST /api/menger/products` |
| تعديل السعر أو أي حقل | `PATCH /api/menger/products/{menger_product_id}` مع `{"store_id":"nasmat-tifl","price":14000}` |
| إيقاف | `PATCH` مع `{"store_id":"nasmat-tifl","status":"stopped"}` |
| تشغيل | `PATCH` مع `{"store_id":"nasmat-tifl","status":"active"}` |
| نفاد أو توفر | `PATCH` مع `{"store_id":"nasmat-tifl","available":false}` |
| حذف | `DELETE /api/menger/products/{menger_product_id}?store_id=nasmat-tifl` |
| قائمة المنتجات المربوطة | `GET /api/menger/products?store_id=nasmat-tifl` |

```json
{
  "store_id": "nasmat-tifl",
  "menger_product_id": "0494b4b1-7b5a-4563-8e9c-f8ad3500c2a2",
  "name": "تراك بناتي",
  "price": 16000,
  "colors": ["وردي", "كريمي"],
  "sizes": "من 1 الى 6 سنوات",
  "fabric": "قطن تركي",
  "lining": "مبطن قطن",
  "description": "",
  "audience": "بناتي",
  "product_type": "تراك",
  "image_urls": ["https://example.com/a.jpg"]
}
```

- المطلوب عند الإنشاء: الاسم والسعر. البقية اختيارية، والرد يذكر بـ`missing` ما ينقص البوت (صور، قياسات، ألوان).
- السعر بالدينار الكامل (`16000`)؛ القيمة `16` مرفوضة.
- الصور روابط `https` أو `images_base64` ‏(JPG/PNG/WEBP، خمسة ميغابايت للصورة)، والمجموع عشر صور. إرسال الصور يستبدل القديمة.
- `audience`: ولادي، بناتي، أطفال للجنسين. `product_type`: نفس قائمة لوحة أنيق.
- التعديل يغيّر الحقول المرسلة فقط، فتبقى التفاصيل المضافة من لوحة أنيق.
- إعادة `POST` بنفس المعرّف تعدّل المنتج ولا تكرره، وإعادة `DELETE` آمنة. رمز المنتج المحذوف لا يُستخدم لغيره.
- الأخطاء: `{"ok": false, "error": "..."}`؛ ‏400 بيانات، 401 مفتاح، 403 متجر، 404 منتج غير موجود، 503 أعد المحاولة.
