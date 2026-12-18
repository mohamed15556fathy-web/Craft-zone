'use strict';
/* ============================================================================
   كتالوج الصلاحيات — المصدر الوحيد للحقيقة (v10.21)
   ----------------------------------------------------------------------------
   كل صلاحية في النظام بتتعرف هنا مرة واحدة: المفتاح، القسم (الموديول)، الاسم
   العربي اللي بيتعرض لمحمد، وسطر قصير يشرح بتسمح بإيه، والصلاحية القديمة اللي
   بتشتغل كبديل لو المستخدم اتسجل قبل ما الصلاحية دي تتقسم (fallback) — كده
   محدش بيفقد وصول عند التحديث.

   الملف ده هو اللي بيغذي:
     • DETAILED_PERMISSIONS و detailedPermissionFallback في server.js
     • أقسام صفحة المستخدمين (users.html) — بتتولد من هنا بسكربت
     • GET /permissions-catalog اللي الأبليكيشن بيقرأ منه نفس القائمة
   ========================================================================== */

const GROUPS = [
  {
    id: 'orders',
    title: 'الأوردرات',
    icon: '📦',
    desc: 'كل حاجة في الأوردر: إنشاؤه، تعديله، اعتماده، حالته، دفعاته، شحنه، وملفاته.',
    items: [
      { key: 'perm_view_orders', label: 'عرض الأوردرات', desc: 'فتح صفحة الأوردرات وشوف تفاصيل أي أوردر.', fallback: null },
      { key: 'perm_add_order', label: 'إضافة أوردر', desc: 'إنشاء أوردر جديد من الصفر.', fallback: null },
      { key: 'perm_edit_order', label: 'تعديل أوردر', desc: 'تعديل بيانات الأوردر وأصنافه ومقاساته.', fallback: null },
      { key: 'perm_delete_order', label: 'حذف أوردر', desc: 'حذف أوردر نهائي من النظام.', fallback: 'perm_edit_order' },
      { key: 'perm_change_status', label: 'تغيير حالة أوردر', desc: 'نقل الأوردر بين مراحل التنفيذ (تحت الإنتاج، القص، الشحن...).', fallback: null },
      { key: 'perm_print_orders', label: 'طباعة وتصدير أوردر', desc: 'طباعة الأوردر أو تصديره PDF.', fallback: 'perm_view_orders' },
      { key: 'perm_order_payments', label: 'تسجيل دفعات الأوردر', desc: 'إضافة أو حذف دفعة مدفوعة على أوردر.', fallback: 'perm_edit_order' },
      { key: 'perm_order_refunds', label: 'مرتجعات الأوردر', desc: 'تسجيل مرتجع على أوردر.', fallback: 'perm_edit_order' },
      { key: 'perm_order_shipping', label: 'الشحن وبوابة بوسطا', desc: 'إنشاء شحنة ومتابعة حالة الشحن.', fallback: 'perm_edit_order' },
      { key: 'perm_order_operations', label: 'خطوات التنفيذ والعهد', desc: 'تسجيل خطوات تنفيذ الأوردر والصرف للصنايعية وشركاء التنفيذ.', fallback: 'perm_view_artisans' },
      { key: 'perm_order_files', label: 'ملفات الأوردر', desc: 'رفع وفتح وحذف ملفات الأوردر (تصميمات ومرفقات).', fallback: 'perm_edit_order' },
      { key: 'perm_export_design', label: 'تصدير وتحميل ملفات التصميم', desc: 'تنزيل ملف التصميم PDF من الأوردر.', fallback: 'perm_view_orders' },
      { key: 'perm_view_artisans', label: 'صفحة الصنايعية والتنفيذ الخارجي', desc: 'فتح صفحة الصنايعية والتنفيذ الخارجي.', fallback: null },
      { key: 'perm_manage_execution_partners', label: 'إدارة شركاء التنفيذ', desc: 'إضافة وتعديل شركاء التنفيذ وتسجيل دفعاتهم.', fallback: 'perm_edit_order' },
    ],
  },
  {
    id: 'customers',
    title: 'العملاء',
    icon: '🧑‍💼',
    desc: 'بيانات العملاء وكشوف حسابهم.',
    items: [
      { key: 'perm_customers', label: 'صفحة العملاء', desc: 'فتح صفحة العملاء وكشف حساب أي عميل.', fallback: null },
      { key: 'perm_manage_customers', label: 'إضافة وتعديل عميل', desc: 'إضافة عميل جديد أو تعديل بياناته.', fallback: 'perm_customers' },
    ],
  },
  {
    id: 'calculator',
    title: 'الحاسبة ومخطط القص',
    icon: '🧮',
    desc: 'أدوات حساب السعر وتخطيط القص.',
    items: [
      { key: 'perm_calculator', label: 'صفحة احسب أوردر', desc: 'فتح حاسبة تكلفة وسعر الأوردر.', fallback: null },
      { key: 'perm_cutting_optimizer', label: 'مخطط القص الذكي', desc: 'فتح مخطط القص وتوزيع القطع على الفرخ.', fallback: 'perm_calculator' },
    ],
  },
  {
    id: 'paper',
    title: 'الورق والمخزن',
    icon: '📄',
    desc: 'مخزون الورق وحركاته وقصّه.',
    items: [
      { key: 'perm_view_inventory', label: 'عرض مخزن الورق', desc: 'شوف أرصدة الورق وأسعاره.', fallback: null },
      { key: 'perm_manage_paper', label: 'إضافة وتعديل الورق', desc: 'إضافة صنف ورق أو تعديل رصيده وسعره.', fallback: 'perm_view_inventory' },
      { key: 'perm_delete_paper', label: 'حذف صنف ورق', desc: 'حذف صنف ورق من المخزن.', fallback: 'perm_manage_paper' },
      { key: 'perm_paper_adjust', label: 'خصم وإرجاع رصيد الورق', desc: 'خصم ورق مستهلك أو إرجاعه للمخزن.', fallback: 'perm_manage_paper' },
      { key: 'perm_cut_paper', label: 'قص الورق', desc: 'تسجيل قص ورق وتنزيله من المخزن.', fallback: 'perm_manage_paper' },
      { key: 'perm_paper_history', label: 'سجل الورق', desc: 'شوف كل حركات الورق.', fallback: 'perm_view_inventory' },
    ],
  },
  {
    id: 'bags',
    title: 'الشنط الجاهزة',
    icon: '🛍️',
    desc: 'مخزون الشنط الجاهزة وحركاته.',
    items: [
      { key: 'perm_view_bags', label: 'عرض مخزن الشنط', desc: 'شوف أرصدة الشنط الجاهزة.', fallback: null },
      { key: 'perm_manage_bags', label: 'إدارة الشنط', desc: 'إضافة وتعديل رصيد الشنط.', fallback: 'perm_view_bags' },
      { key: 'perm_delete_bags', label: 'حذف شنطة من المخزن', desc: 'حذف صنف شنطة جاهزة.', fallback: 'perm_manage_bags' },
      { key: 'perm_bags_history', label: 'سجل الشنط', desc: 'شوف كل حركات الشنط.', fallback: 'perm_view_bags' },
    ],
  },
  {
    id: 'handles',
    title: 'اليد',
    icon: '🖐️',
    desc: 'مخزون اليد وحركاته.',
    items: [
      { key: 'perm_view_handles', label: 'عرض مخزن اليد', desc: 'شوف أرصدة اليد.', fallback: null },
      { key: 'perm_manage_handles', label: 'إدارة اليد', desc: 'إضافة وتعديل رصيد اليد.', fallback: 'perm_view_handles' },
      { key: 'perm_delete_handles', label: 'حذف يد من المخزن', desc: 'حذف صنف يد من المخزن.', fallback: 'perm_manage_handles' },
      { key: 'perm_handles_history', label: 'سجل اليد', desc: 'شوف كل حركات اليد.', fallback: 'perm_view_handles' },
    ],
  },
  {
    id: 'production',
    title: 'الإنتاج وأوامر التشغيل',
    icon: '🏭',
    desc: 'أوامر الإنتاج وتسليم الشغلانة.',
    items: [
      { key: 'perm_view_production', label: 'عرض أوامر الإنتاج', desc: 'شوف أوامر التشغيل وحالتها.', fallback: 'perm_view_artisans' },
      { key: 'perm_manage_production', label: 'إدارة أوامر الإنتاج', desc: 'إنشاء أمر إنتاج أو تسليمه وتعديله.', fallback: 'perm_manage_bags' },
      { key: 'perm_create_production', label: 'إنشاء أمر إنتاج', desc: 'إنشاء أمر تشغيل من الأوردر أو من مخطط القص.', fallback: 'perm_manage_production' },
      { key: 'perm_complete_production', label: 'تسليم أمر إنتاج', desc: 'تسليم أمر تشغيل وتنزيله من التشغيل.', fallback: 'perm_manage_production' },
    ],
  },
  {
    id: 'workshop',
    title: 'الورشة',
    icon: '👷',
    desc: 'الصنايعية وساعاتهم والمقاولة والسلف والخصومات وكشف الأسبوع.',
    items: [
      { key: 'perm_view_workshop', label: 'عرض صفحة الورشة', desc: 'فتح صفحة الورشة وشوف الصنايعية والسلف.', fallback: null },
      { key: 'perm_manage_workshop', label: 'إدارة الورشة', desc: 'إضافة وتعديل الصنايعية وأجورهم والشغل والمصروفات.', fallback: null },
      { key: 'perm_workshop_deductions', label: 'تسجيل خصومات الصنايعية', desc: 'إضافة وحذف خصم بالساعات أو بالفلوس مع سببه.', fallback: 'perm_manage_workshop' },
      { key: 'perm_workshop_advances', label: 'تسجيل سلف الصنايعية', desc: 'تسجيل سلفة لصنايعي وحذفها.', fallback: 'perm_manage_workshop_payouts' },
      { key: 'perm_workshop_approve', label: 'اعتماد كشف الأسبوع وقبض الصنايعية', desc: 'اعتماد كشف حساب الصنايعي وتسجيل القبض باسمه.', fallback: 'perm_manage_workshop_payouts' },
      { key: 'perm_manage_workshop_payouts', label: 'سلف وقبض الورشة', desc: 'كل حركات السلف والقبض الأسبوعي.', fallback: 'perm_manage_workshop' },
      { key: 'perm_manage_workshop_capital', label: 'رأس مال وخزنة الورشة', desc: 'إضافة أو سحب رأس مال الورشة وتسويات خزنتها.', fallback: 'perm_manage_workshop' },
      { key: 'perm_view_workshop_totals', label: 'إجماليات الورشة المالية', desc: 'شوف أرقام خزنة الورشة وتكلفة التشغيل والمستحقات.', fallback: 'perm_manage_workshop' },
      { key: 'perm_workshop_workers', label: 'إضافة وتعديل صنايعية', desc: 'تسجيل صنايعي جديد أو تعديل بياناته وأجره وإيقافه.', fallback: 'perm_manage_workshop' },
      { key: 'perm_workshop_workers_delete', label: 'حذف صنايعي', desc: 'حذف صنايعي ملوش حركات مسجلة.', fallback: 'perm_workshop_workers' },
      { key: 'perm_workshop_attendance', label: 'تسجيل يوميات وساعات ومقاولات', desc: 'تسجيل يومية أو ساعات أو مقاولة أو تركيب يد للصنايعية.', fallback: 'perm_manage_workshop' },
      { key: 'perm_workshop_attendance_delete', label: 'إلغاء يومية أو مقاولة', desc: 'حذف سطر يومية أو مقاولة أو تركيب يد.', fallback: 'perm_workshop_attendance' },
      { key: 'perm_workshop_output', label: 'تسجيل وتعديل إنتاج الورشة اليومي', desc: 'إضافة أو تعديل إنتاج يومي بند بند.', fallback: 'perm_manage_workshop' },
      { key: 'perm_workshop_output_delete', label: 'إلغاء سطر إنتاج يومي', desc: 'حذف سطر إنتاج مع تسجيل الإلغاء في سجل الورشة.', fallback: 'perm_workshop_output' },
      { key: 'perm_workshop_rates', label: 'تسعير شغل الورشة', desc: 'تسجيل سعر تصنيع جديد بتاريخ سريان وتكلفة الوحدة.', fallback: 'perm_manage_workshop' },
      { key: 'perm_workshop_costs', label: 'مصاريف وإنتاج الورشة المسجل', desc: 'تسجيل مصروف ورشة أو شغلانة إنتاج قديمة وتعديلها.', fallback: 'perm_manage_workshop' },
      { key: 'perm_workshop_costs_delete', label: 'إلغاء مصروف أو إنتاج ورشة', desc: 'حذف مصروف ورشة أو شغلانة إنتاج.', fallback: 'perm_workshop_costs' },
      { key: 'perm_workshop_export', label: 'تصدير سجل الورشة', desc: 'تنزيل سجل حركات الورشة CSV.', fallback: 'perm_view_workshop_totals' },
    ],
  },
  {
    id: 'accounts',
    title: 'الحسابات والسيولة',
    icon: '💰',
    desc: 'الحسابات والسيولة والعهد والأصول ورأس المال.',
    items: [
      { key: 'perm_view_accounts', label: 'عرض الحسابات', desc: 'فتح صفحة الحسابات والملخصات.', fallback: null },
      { key: 'perm_view_financial_totals', label: 'عرض الإجماليات المالية', desc: 'شوف إجمالي المبيعات والتكاليف والمصاريف وصافي الربح.', fallback: 'perm_view_accounts' },
      { key: 'perm_view_current_cash_total', label: 'كارت السيولة الحالية', desc: 'شوف كارت السيولة الحالية وتفاصيل سجلها.', fallback: 'perm_view_accounts' },
      { key: 'perm_view_cash_flow_totals', label: 'كروت الداخل والخارج', desc: 'شوف إجمالي الداخل وإجمالي الخارج.', fallback: 'perm_view_accounts' },
      { key: 'perm_view_inventory_total_value', label: 'كارت إجمالي قيمة المخزون', desc: 'شوف قيمة مخزون الورق واليد والشنط.', fallback: 'perm_view_accounts' },
      { key: 'perm_view_assets_total', label: 'كارت إجمالي الموجودات', desc: 'شوف الموجودات والالتزامات وصافي الموجودات.', fallback: 'perm_view_accounts' },
      { key: 'perm_view_fixed_assets', label: 'كارت الأصول الثابتة', desc: 'شوف قيمة وسجل المكن والمعدات.', fallback: 'perm_view_accounts' },
      { key: 'perm_manage_fixed_assets', label: 'شراء وتعديل الأصول', desc: 'إضافة وتعديل وحذف أصل مع الخصم من السيولة.', fallback: 'perm_view_fixed_assets' },
      { key: 'perm_view_purchase_totals', label: 'إجمالي سعر الشراء', desc: 'شوف إجمالي قيم الشراء.', fallback: 'perm_view_accounts' },
      { key: 'perm_view_selling_totals', label: 'إجمالي سعر البيع', desc: 'شوف إجمالي قيم البيع.', fallback: 'perm_view_accounts' },
      { key: 'perm_manage_current_cash', label: 'إدارة السيولة الحالية', desc: 'فتح وتعديل سجل السيولة الحالية.', fallback: 'perm_view_accounts' },
      { key: 'perm_withdraw_cashbox', label: 'إخراج من الخزنة', desc: 'تسجيل صرف أو تحويل خارج من خزنة الشركة.', fallback: 'perm_manage_current_cash' },
      { key: 'perm_use_admin_cash_on_expense', label: 'الخصم من عهدة الشغل', desc: 'اختيار مستخدم للخصم من عهدته عند تسجيل مصروف.', fallback: 'perm_manage_expenses' },
      { key: 'perm_assign_any_work_custody', label: 'إسناد العهدة لأي مستخدم', desc: 'إسناد العهدة لأي مستخدم نشط، مش لنفسه بس.', fallback: 'perm_use_admin_cash_on_expense' },
      { key: 'perm_view_admin_cash', label: 'عرض عهدة الشغل', desc: 'شوف سجل عهدة الشغل لكل مستخدم.', fallback: 'perm_view_accounts' },
      { key: 'perm_manage_admin_cash', label: 'إسناد وتحويل عهدة الشغل', desc: 'إسناد عهدة أو تحويل بين المستخدمين.', fallback: 'perm_manage_expenses' },
      { key: 'perm_edit_admin_cash_records', label: 'تعديل عهدة الشغل', desc: 'تعديل حركات عهدة الشغل.', fallback: 'perm_manage_admin_cash' },
      { key: 'perm_delete_admin_cash_records', label: 'حذف عهدة الشغل', desc: 'حذف حركات عهدة الشغل اليدوية.', fallback: 'perm_edit_admin_cash_records' },
      { key: 'perm_edit_cash_records', label: 'تعديل سجل السيولة', desc: 'تعديل حركات السيولة الحالية.', fallback: 'perm_manage_current_cash' },
      { key: 'perm_delete_cash_records', label: 'حذف سجل السيولة', desc: 'حذف حركات السيولة الحالية.', fallback: 'perm_edit_cash_records' },
      { key: 'perm_manage_cash_adjustments', label: 'تسويات السيولة', desc: 'إضافة تسوية بالزيادة أو النقص على السيولة.', fallback: 'perm_manage_expenses' },
      { key: 'perm_view_capital', label: 'عرض رأس المال', desc: 'شوف إعدادات وملخص رأس المال.', fallback: 'perm_view_accounts' },
      { key: 'perm_manage_capital_settings', label: 'إعدادات رأس المال', desc: 'تعديل رقم رأس المال الافتتاحي وإعداداته.', fallback: 'perm_manage_expenses' },
      { key: 'perm_view_cash_reconciliation', label: 'مطابقة خزنة الورشة', desc: 'شوف مطابقة خزنة الورشة مع سيولة المصنع.', fallback: 'perm_view_accounts' },
    ],
  },
  {
    id: 'expenses',
    title: 'المصاريف',
    icon: '🧾',
    desc: 'تسجيل المصاريف والإعلانات وتعديلها.',
    items: [
      { key: 'perm_view_expenses', label: 'عرض سجل المصاريف', desc: 'شوف المصاريف المسجلة.', fallback: 'perm_view_accounts' },
      { key: 'perm_manage_expenses', label: 'إدارة المصاريف', desc: 'إضافة مصروف جديد.', fallback: null },
      { key: 'perm_edit_expense_records', label: 'تعديل المصاريف', desc: 'تعديل مصروف مسجل.', fallback: 'perm_manage_expenses' },
      { key: 'perm_delete_expense_records', label: 'حذف المصاريف', desc: 'حذف مصروف مسجل.', fallback: 'perm_edit_expense_records' },
      { key: 'perm_view_ads_expenses', label: 'عرض مصاريف الإعلانات', desc: 'شوف مصاريف الإعلانات وملخصها.', fallback: 'perm_view_expenses' },
      { key: 'perm_manage_ads_expenses', label: 'إدارة مصاريف الإعلانات', desc: 'إضافة وتعديل مصاريف الإعلانات.', fallback: 'perm_manage_expenses' },
    ],
  },
  {
    id: 'purchases',
    title: 'المشتريات والموردين',
    icon: '🚚',
    desc: 'فواتير الشراء والموردين ودفعاتهم.',
    items: [
      { key: 'perm_suppliers', label: 'صفحة الموردين', desc: 'إدارة الموردين وكشف حساب كل مورد.', fallback: null },
      { key: 'perm_purchases', label: 'صفحة المشتريات', desc: 'فتح صفحة المشتريات وشوف الفواتير.', fallback: null },
      { key: 'perm_manage_purchases', label: 'إضافة فاتورة شراء', desc: 'تسجيل فاتورة شراء جديدة.', fallback: 'perm_purchases' },
      { key: 'perm_edit_purchases', label: 'تعديل فاتورة شراء', desc: 'تعديل أصناف وكميات وأسعار فاتورة مسجلة.', fallback: 'perm_manage_purchases' },
      { key: 'perm_delete_purchases', label: 'حذف فاتورة شراء', desc: 'حذف فاتورة شراء أو مجموعة فواتير.', fallback: 'perm_edit_purchases' },
      { key: 'perm_manage_purchase_payments', label: 'دفعات الموردين', desc: 'تسجيل وحذف دفعة لمورد على فاتورة.', fallback: 'perm_manage_purchases' },
    ],
  },
  {
    id: 'debts',
    title: 'المديونيات',
    icon: '📉',
    desc: 'المديونيات وسدادها.',
    items: [
      { key: 'perm_view_debts', label: 'عرض المديونيات', desc: 'فتح صفحة المديونيات وكشوفها.', fallback: null },
      { key: 'perm_manage_debts', label: 'إدارة المديونيات', desc: 'إضافة مديونية وسدادها وحذفها.', fallback: 'perm_view_debts' },
      { key: 'perm_pay_debts', label: 'تسجيل دفعة على مديونية', desc: 'تحصيل أو دفع دفعة على مديونية.', fallback: 'perm_manage_debts' },
      { key: 'perm_delete_debts', label: 'حذف مديونية أو دفعة', desc: 'حذف مديونية أو دفعة مسجلة.', fallback: 'perm_manage_debts' },
    ],
  },
  {
    id: 'partners',
    title: 'الشركاء',
    icon: '🤝',
    desc: 'الشركاء وحركاتهم والمرابحة.',
    items: [
      { key: 'perm_view_partners', label: 'عرض صفحة الشركاء', desc: 'فتح صفحة الشركاء وكشوفهم.', fallback: null },
      { key: 'perm_manage_partner_transactions', label: 'إدارة حركات الشركاء', desc: 'سحوبات وعهد وحركات الشركاء.', fallback: 'perm_view_partners' },
      { key: 'perm_delete_partner_entries', label: 'حذف حركة شريك', desc: 'حذف إيداع أو سحب أو تسوية أو مرابحة لشريك.', fallback: 'perm_manage_partner_transactions' },
      { key: 'perm_manage_financial_partners', label: 'إدارة أسماء الشركاء', desc: 'إضافة وتعديل وحذف الشركاء.', fallback: 'perm_manage_partner_transactions' },
      { key: 'perm_manage_murabaha_financing', label: 'إدارة تمويلات المرابحة', desc: 'تمويلات المرابحة وصرف دفعات للممولين.', fallback: 'perm_manage_partner_transactions' },
    ],
  },
  {
    id: 'traders',
    title: 'التجار',
    icon: '🏪',
    desc: 'حسابات التجار وهوامشهم وطلباتهم ودفعاتهم.',
    items: [
      { key: 'perm_view_traders', label: 'عرض صفحة التجار', desc: 'فتح صفحة التجار وكشوفهم.', fallback: null },
      { key: 'perm_manage_traders', label: 'إدارة التجار', desc: 'إضافة وتعديل تاجر وأوردراته.', fallback: null },
      { key: 'perm_delete_traders', label: 'حذف تاجر', desc: 'حذف حساب تاجر.', fallback: 'perm_manage_traders' },
      { key: 'perm_trader_margin', label: 'تعديل نسبة ربح التاجر', desc: 'تغيير هامش الربح لتاجر أو لكل التجار.', fallback: 'perm_manage_traders' },
      { key: 'perm_trader_order_requests', label: 'اعتماد طلبات التجار', desc: 'قبول أو رفض طلب تاجر من الحاسبة.', fallback: 'perm_manage_traders' },
      { key: 'perm_manage_trader_payments', label: 'دفعات التجار', desc: 'تسجيل وحذف دفعات التجار وإرفاق الإيصالات.', fallback: 'perm_manage_traders' },
      { key: 'perm_delete_trader_payments', label: 'حذف دفعة تاجر', desc: 'حذف دفعة مسجلة لتاجر.', fallback: 'perm_manage_trader_payments' },
    ],
  },
  {
    id: 'reports',
    title: 'التقارير',
    icon: '📊',
    desc: 'تقارير الإدارة والربحية.',
    items: [
      { key: 'perm_view_reports', label: 'صفحة التقارير', desc: 'فتح صفحة التقارير.', fallback: null },
      { key: 'perm_export_reports', label: 'تصدير وطباعة التقارير', desc: 'تصدير أي تقرير PDF أو Excel.', fallback: 'perm_view_reports' },
    ],
  },
  {
    id: 'logs',
    title: 'السجلات',
    icon: '🧾',
    desc: 'سجلات التكاليف والمبيعات وسجل الأدمن.',
    items: [
      { key: 'perm_view_cost_logs', label: 'سجل التكاليف', desc: 'شوف سجل التكاليف على الأوردرات.', fallback: 'perm_view_accounts' },
      { key: 'perm_view_sales_logs', label: 'سجل المبيعات', desc: 'شوف سجل المبيعات والأرباح.', fallback: 'perm_view_accounts' },
      { key: 'perm_activity_logs', label: 'سجل الأدمن', desc: 'فتح سجل النشاط والجلسات.', fallback: null },
      { key: 'perm_edit_activity_records', label: 'تعديل عمليات السيستم', desc: 'تعديل وصف عملية داخل السجل.', fallback: 'perm_activity_logs' },
      { key: 'perm_delete_activity_records', label: 'حذف عمليات السيستم', desc: 'حذف عملية من السجل.', fallback: 'perm_edit_activity_records' },
    ],
  },
  {
    id: 'users',
    title: 'المستخدمين والصلاحيات',
    icon: '🔐',
    desc: 'إنشاء المستخدمين وتعديل صلاحياتهم.',
    items: [
      { key: 'perm_users', label: 'صفحة المستخدمين', desc: 'فتح صفحة المستخدمين وشوف الصلاحيات.', fallback: null },
      { key: 'perm_manage_users', label: 'إضافة وتعديل مستخدم', desc: 'إنشاء مستخدم جديد أو تعديل بياناته وصلاحياته.', fallback: 'perm_users' },
      { key: 'perm_delete_users', label: 'حذف مستخدم', desc: 'حذف مستخدم من النظام.', fallback: 'perm_manage_users' },
      { key: 'perm_reset_passwords', label: 'تغيير كلمات السر', desc: 'تغيير كلمة سر أي مستخدم.', fallback: 'perm_manage_users' },
    ],
  },
  {
    id: 'system',
    title: 'النظام والإعدادات',
    icon: '⚙️',
    desc: 'إعدادات السيستم والمتجر وفحص النظام والنسخ الاحتياطي.',
    items: [
      { key: 'perm_system_config', label: 'إعدادات السيستم', desc: 'فتح إعدادات السيستم وتعديل القوائم العامة.', fallback: null },
      { key: 'perm_view_health', label: 'فحص النظام', desc: 'فتح صفحة فحص صحة النظام.', fallback: 'perm_system_config' },
      { key: 'perm_repair_health', label: 'إصلاح مشاكل النظام', desc: 'تشغيل الإصلاح التلقائي للمشاكل المكتشفة.', fallback: 'perm_view_health' },
      { key: 'perm_store_settings', label: 'إعدادات المتجر والربط', desc: 'إعدادات الربط مع موقع البيع والمزامنة.', fallback: 'perm_system_config' },
      { key: 'perm_store_sync_push', label: 'دفع تحديثات للمتجر', desc: 'تشغيل مزامنة فورية مع المتجر.', fallback: 'perm_store_settings' },
      { key: 'perm_app_settings', label: 'إعدادات الأبليكيشن', desc: 'رابط تحميل الأبليكيشن وإعداداته العامة.', fallback: 'perm_system_config' },
      { key: 'perm_backup_restore', label: 'النسخ الاحتياطي', desc: 'تصدير واستيراد نسخة احتياطية.', fallback: null },
      { key: 'perm_restore_backup', label: 'استعادة نسخة احتياطية', desc: 'رفع نسخة واستبدال بيانات النظام.', fallback: 'perm_backup_restore' },
      { key: 'perm_act_as_other_admin', label: 'العمل باسم أدمن آخر', desc: 'صلاحية قديمة عامة للعمل باسم مستخدم آخر.', fallback: 'perm_system_config' },
    ],
  },
];

const ITEMS = GROUPS.flatMap((g) => g.items.map((item) => ({ ...item, group: g.id, groupTitle: g.title })));
const KEYS = ITEMS.map((i) => i.key);
const BY_KEY = Object.fromEntries(ITEMS.map((i) => [i.key, i]));

function groupOf(key) {
  return BY_KEY[key] ? BY_KEY[key].group : 'other';
}

/** سلسلة البدائل: المفتاح نفسه ثم أي صلاحية قديمة بتغطيه. */
function fallbackChain(key) {
  const out = [];
  let cur = key;
  const seen = new Set();
  while (cur && BY_KEY[cur] && !seen.has(cur)) {
    seen.add(cur);
    const fb = BY_KEY[cur].fallback;
    if (!fb) break;
    out.push(fb);
    cur = fb;
  }
  return out;
}

module.exports = { GROUPS, ITEMS, KEYS, BY_KEY, groupOf, fallbackChain };
